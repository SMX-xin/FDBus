/*
 * Copyright (C) 2015   Jeremy Chen jeremy_cz@yahoo.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "CIntraNameProxy.h"
#include <fdbus/CFdbContext.h>
#include <fdbus/CFdbMessage.h>
#include <fdbus/CBaseServer.h>
#include <fdbus/CBaseSocketFactory.h>
#include <fdbus/CFdbSession.h>
#include <utils/CNsConfig.h>
#include <utils/Log.h>
#include <fdbus/CFdbWatchdog.h>

namespace ipc {
namespace fdbus {
#define FDB_MSG_TYPE_NSP_SUBSCRIBE (FDB_MSG_TYPE_SYSTEM - 1)

class CNSProxyMsg : public CFdbMessage
{
public:
    CNSProxyMsg(FdbContextId_t ctx_id, FdbEndpointId_t ep_id)
        : CFdbMessage()
        , mReqCtxId(ctx_id)
        , mReqEpId(ep_id)
    {
    }
    CNSProxyMsg(FdbMsgCode_t code, FdbContextId_t ctx_id, FdbEndpointId_t ep_id)
        : CFdbMessage(code)
        , mReqCtxId(ctx_id)
        , mReqEpId(ep_id)
    {
    }
    CNSProxyMsg(NFdbBase::CFdbMessageHeader &head
                      , CFdbSession *session
                      , FdbContextId_t ctx_id
                      , FdbEndpointId_t ep_id)
        : CFdbMessage(head, session)
        , mReqCtxId(ctx_id)
        , mReqEpId(ep_id)
    {
    }
    FdbMessageType_t getTypeId()
    {
        return FDB_MSG_TYPE_NSP_SUBSCRIBE;
    }

    FdbContextId_t mReqCtxId;
    FdbEndpointId_t mReqEpId;
protected:
    CFdbMessage *clone(NFdbBase::CFdbMessageHeader &head
                       , CFdbSession *session)
    {
        return new CNSProxyMsg(head, session, mReqCtxId, mReqEpId);
    }
};

CIntraNameProxy::CIntraNameProxy()
    : mConnectTimer(this)
    , mNotificationCenter(this)
    , mEnableReconnectToNS(true)
    , mNsWatchdogListener(0)
{
    mName  = std::to_string(CBaseThread::getPid());
    mName += "-nsproxy(local)";
    worker(mContext);
    mConnectTimer.attach(mContext, false);
}

bool CIntraNameProxy::connectToNameServer()
{
    if (connected())
    {
        return true;
    }
    const char *url;
#if defined(__WIN32__) || defined(CONFIG_FORCE_LOCALHOST)
    url = CNsConfig::getNameServerTCPUrl(TCPSecureEnabled());
#else
    url = CNsConfig::getNameServerIPCUrl();
#endif
    // timer will stop if connected since onOnline() will be called
    // upon success
    doConnect(url);
    if (!connected())
    {
        mConnectTimer.fire();
        return false;
    }

    return true;
}

CIntraNameProxy::CConnectTimer::CConnectTimer(CIntraNameProxy *proxy)
    : CMethodLoopTimer<CIntraNameProxy>(CNsConfig::getNsReconnectInterval(), false,
                                   proxy, &CIntraNameProxy::onConnectTimer)
{
}

void CIntraNameProxy::CConnectTimer::fire()
{
    enableOneShot(CNsConfig::getNsReconnectInterval());
}

void CIntraNameProxy::listenOnService(const char *svc_name, FdbContextId_t ctx_id, FdbEndpointId_t ep_id)
{
    if (connected())
    {
        CFdbMsgSubscribeList subscribe_list;
        addNotifyItem(subscribe_list, NFdbBase::NTF_SERVICE_ONLINE, svc_name);
        subscribe(subscribe_list, new CNSProxyMsg(ctx_id, ep_id));
    }
}

void CIntraNameProxy::listenOnService(const char *svc_name, CBaseEndpoint *endpoint)
{
    listenOnService(svc_name, endpoint->context()->ctxId(), endpoint->epid());
}

void CIntraNameProxy::removeServiceListener(const char *svc_name)
{
    if (connected())
    {
        unsubscribeListener(NFdbBase::NTF_SERVICE_ONLINE, svc_name);
    }
}

void CIntraNameProxy::addAddressListener(const char *svc_name)
{
    if (connected())
    {
        subscribeListener(NFdbBase::NTF_MORE_ADDRESS, svc_name);
    }
}

void CIntraNameProxy::removeAddressListener(const char *svc_name)
{
    if (connected())
    {
        unsubscribeListener(NFdbBase::NTF_MORE_ADDRESS, svc_name);
    }
}

void CIntraNameProxy::registerService(const char *svc_name, CBaseEndpoint *endpoint)
{
    if (!connected())
    {
        return;
    }
    CFdbMessage *msg = new CNSProxyMsg(NFdbBase::REQ_ALLOC_SERVICE_ADDRESS,
                                       endpoint->context()->ctxId(), endpoint->epid());
    NFdbBase::FdbMsgServerName msg_svc_name;
    msg_svc_name.set_name(svc_name);
    msg_svc_name.set_endpoint_name(endpoint->name());
    msg_svc_name.set_allow_tcp_normal(endpoint->TCPEnabled());
    msg_svc_name.set_allow_tcp_secure(endpoint->TCPSecureEnabled());
    msg_svc_name.set_exportable_level(endpoint->exportableLevel());
    CFdbParcelableBuilder builder(msg_svc_name);
    invoke(msg, builder);
}

void CIntraNameProxy::unregisterService(const char *svc_name)
{
    if (!connected())
    {
        return;
    }
    NFdbBase::FdbMsgServerName msg_svc_name;
    msg_svc_name.set_name(svc_name);
    CFdbParcelableBuilder builder(msg_svc_name);
    send(NFdbBase::REQ_UNREGISTER_SERVICE, builder);
}

void CIntraNameProxy::doConnectToServer(CFdbBaseContext *context, FdbEndpointId_t ep_id,
                                        NFdbBase::FdbMsgAddressList &msg_addr_list, bool is_init_response)
{
    auto svc_name = msg_addr_list.service_name().c_str();
    const std::string &host_name = msg_addr_list.host_name();
    bool is_offline = msg_addr_list.address_list().empty();
    int32_t udp_success_count = 0;
    int32_t udp_failure_count = 0;
    int32_t tcp_failure_count = 0;
    
    auto &container = context->getEndpoints().getContainer();
    for (auto ep_it = container.begin(); ep_it != container.end(); ++ep_it)
    {
        if (ep_it->second->role() != FDB_OBJECT_ROLE_CLIENT)
        {
            continue;
        }
        auto client = fdb_dynamic_cast_if_available<CBaseClient *>(ep_it->second);
        if (!client)
        {
            LOG_E("CIntraNameProxy: Fail to convert to CBaseEndpoint!\n");
            continue;
        }
        if (client->nsName().compare(svc_name))
        {
            continue;
        }
        if (fdbValidFdbId(ep_id) && (ep_id != client->epid()))
        {
            continue;
        }

        if (is_offline)
        {
            if (client->hostConnected(host_name.c_str()))
            {
                // only disconnect the connected server (host name should match)
                client->doDisconnect();
                LOG_E("CIntraNameProxy Client %s is disconnected by %s!\n", svc_name, host_name.c_str());
            }
            else if (client->connected())
            {
                LOG_I("CIntraNameProxy: Client %s ignore disconnect from %s.\n", svc_name, host_name.c_str());
            }
        }
        else
        {
            CConnectionInfo conn_info = {&msg_addr_list.service_name(),
                                         &msg_addr_list.endpoint_name(),
                                         &msg_addr_list.host_name(),
                                         &msg_addr_list.domain_name(),
                                         msg_addr_list.is_local()};
            if (client->connectionEnabled(conn_info))
            {
                if (msg_addr_list.has_token_list())
                {
                    client->importTokens(msg_addr_list.token_list().tokens());
                }

                client->local(msg_addr_list.is_local());

                // for client, size of addr_list is always 1, which is ensured by name server
                auto &addr_list = msg_addr_list.address_list();
                bool udp_failure = false;
                bool udp_success = false;
                bool tcp_failure = false;
                //TODO: put secure address before normal address 
                for (auto it = addr_list.vpool().begin(); it != addr_list.vpool().end(); ++it)
                {
                    int32_t udp_port = FDB_INET_PORT_INVALID;
                    if (it->has_udp_port())
                    {
                        udp_port = it->udp_port();
                    }

                    auto session_container = client->doConnect(it->tcp_ipc_url().c_str(),
                                                               host_name.c_str(), udp_port);
                    if (session_container)
                    {
                        if (client->UDPEnabled() && (it->address_type() != FDB_SOCKET_IPC)
                            && (udp_port > FDB_INET_PORT_NOBIND))
                        {
                            CFdbSocketInfo socket_info;
                            if (!session_container->getUDPSocketInfo(socket_info) ||
                                (!FDB_VALID_PORT(socket_info.mAddress->mPort)))
                            {
                                udp_failure = true;
                            }
                            else
                            {
                                udp_success = true;
                            }
                        }
                    }
                    else
                    {
                        tcp_failure = true;
                    }
                }
                if (udp_failure)
                {
                    udp_failure_count++;
                }
                if (udp_success)
                {
                    udp_success_count++;
                }
                if (tcp_failure)
                {
                    tcp_failure_count++;
                }
            }
        }
    }
    if (!is_offline && udp_failure_count)
    {
        // msg->isInitialResponse() true: client starts after server; UDP port will be
        //                                allocated for each client
        //                          false: client starts before server; only one UDP port
        //                                is allocated. Subsequent allocation shall be
        //                                triggered manually
        // if client starts before server, once server appears, only one event is
        // received by client process. If more than one client connects to the same
        // server in the same process, shall ask name server to allocate UDP port
        // for each client. A calling to listenOnService() will lead to a
        // broadcast of server address with isInitialResponse() being true. Only
        // UDP port will be valid and TCP address will be discussed in subsequent broadcast.
        int32_t nr_request = 0;
        if (!is_init_response)
        {   // client starts before server and at least one fails to bind UDP: In this case
            // we should send requests of the same number as failures in the hope that we
            // can get enough response with new UDP port ID
            nr_request = udp_failure_count;
        }
        else if (!(is_init_response && udp_success_count))
        {   // client starts after server and none success to bind UDP: in this case only
            // one request is needed since there are several other requesting on-going
            nr_request = 1;
        }
        if (tcp_failure_count && !nr_request)
        {
            nr_request = 1;
        }
        for (int32_t i = 0; i < nr_request; ++i)
        {
            LOG_E("CIntraNameProxy: Server: %s: requesting next UDP...\n", svc_name);
            listenOnService(svc_name, context->ctxId(), ep_id);
        }
    }
}

void CIntraNameProxy::onBroadcast(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    switch (msg->code())
    {
        case NFdbBase::NTF_SERVICE_ONLINE:
        {
            FdbContextId_t ctx_id = FDB_INVALID_ID;
            FdbEndpointId_t ep_id = FDB_INVALID_ID;
            if (msg->isInitialResponse() && (msg->getTypeId() == FDB_MSG_TYPE_NSP_SUBSCRIBE))
            {
                auto nsp_msg = castToMessage<CNSProxyMsg *>(msg_ref);
                ctx_id = nsp_msg->mReqCtxId;
                ep_id = nsp_msg->mReqEpId;
            }
            connectToServer(msg, ctx_id, ep_id);
        }
        break;
        case NFdbBase::NTF_MORE_ADDRESS:
        {
            bindAddress(msg, FDB_INVALID_ID, FDB_INVALID_ID);
        }
        break;
        case NFdbBase::NTF_HOST_INFO:
        {
            NFdbBase::FdbMsgHostInfo msg_host_info;
            CFdbParcelableParser parser(msg_host_info);
            if (!msg->deserialize(parser))
            {
                return;
            }
            mHostName = msg_host_info.name();
            CHostNameReady name_ready(mHostName);
            mNotificationCenter.notify(name_ready);
        }
        break;
        case NFdbBase::NTF_WATCHDOG:
        {
            if (!mNsWatchdogListener)
            {
                return;
            }
            CFdbMsgProcessList msg_process_list;
            CFdbParcelableParser parser(msg_process_list);
            if (!msg->deserialize(parser))
            {
                return;
            }
            auto &process_list = msg_process_list.process_list();
            tNsWatchdogList output_process_list;
            for (auto it = process_list.vpool().begin(); it != process_list.vpool().end(); ++it)
            {
                CNsWatchdogItem item(it->client_name().c_str(), it->pid());
                output_process_list.push_back(std::move(item));
            }
            mNsWatchdogListener(output_process_list);
        }
        break;
        default:
        break;
    }
}

void CIntraNameProxy::doBindAddress(CFdbBaseContext *context, FdbEndpointId_t ep_id,
                                    NFdbBase::FdbMsgAddressList &msg_addr_list, bool force_rebind)
{
    auto svc_name = msg_addr_list.service_name().c_str();
    NFdbBase::FdbMsgAddrBindResults bound_list;

    bound_list.service_name(msg_addr_list.service_name());
    auto &container = context->getEndpoints().getContainer();
    for (auto ep_it = container.begin(); ep_it != container.end(); ++ep_it)
    {
        if (ep_it->second->role() != FDB_OBJECT_ROLE_SERVER)
        {
            continue;
        }
        auto server = fdb_dynamic_cast_if_available<CBaseServer *>(ep_it->second);
        if (server->nsName().compare(svc_name))
        {
            continue;
        }
        if (fdbValidFdbId(ep_id))
        {
            if (ep_id == server->epid())
            {   // indicate that we've own a valid service name
                server->validSvcName(true);
            }
            else
            {
                continue;
            }
        }
        else if (!server->validSvcName())
        {   // We come here since address is broadcasted from name server
            // If the server doesn't own a name yet, skip it.
            LOG_E("CIntraNameProxy: Unable to bind for server %s - %s since it doesn't own a service name!\n",
                    server->name().c_str(), server->nsName().c_str());
            continue;
        }

        if (msg_addr_list.has_token_list() && server->importTokens(msg_addr_list.token_list().tokens()))
        {
            server->updateSecurityLevel();
        }

        auto &addr_list = msg_addr_list.address_list();
        if (force_rebind)
        {
            server->doUnbind();
        }
        for (auto it = addr_list.vpool().begin(); it != addr_list.vpool().end(); ++it)
        {
            auto *addr_status = bound_list.add_address_list();
            const std::string &tcp_ipc_url = it->tcp_ipc_url();
            addr_status->request_address(tcp_ipc_url);
            int32_t udp_port = FDB_INET_PORT_INVALID;
            if (it->has_udp_port())
            {
                udp_port = it->udp_port();
            }
            CServerSocket *sk = server->doBind(tcp_ipc_url.c_str(), udp_port);
            if (!sk)
            {
                continue;
            }
            int32_t bound_port = FDB_INET_PORT_INVALID;
            CFdbSocketInfo info;
            std::string url;
            auto char_url = tcp_ipc_url.c_str();
            sk->getSocketInfo(info);
            if (it->address_type() == FDB_SOCKET_TCP)
            {
                if (it->tcp_port() == info.mAddress->mPort)
                {
                    addr_status->bind_address(tcp_ipc_url);
                }
                else
                {
                    if (it->tcp_port())
                    {
                        LOG_W("CIntraNameProxy: Server: %s, port %d is intended but get %d.\n",
                               svc_name, it->tcp_port(), info.mAddress->mPort);
                    }
                    CBaseSocketFactory::buildUrl(url, it->tcp_ipc_address().c_str(), info.mAddress->mPort,
                                                 it->is_secure());
                    addr_status->bind_address(url);
                    char_url = url.c_str();
                }
                if (server->UDPEnabled())
                {
                    CFdbSocketInfo socket_info;
                    if (sk->getUDPSocketInfo(socket_info) && FDB_VALID_PORT(socket_info.mAddress->mPort))
                    {
                        bound_port = socket_info.mAddress->mPort;
                    }
                }
            }
            else
            {
                addr_status->bind_address(tcp_ipc_url);
            }
            addr_status->set_udp_port(bound_port);

            if (FDB_VALID_PORT(bound_port))
            {
                LOG_I("CIntraNameProxy: Server: %s, address %s UDP %d is bound.\n",
                      svc_name, char_url, bound_port);
            }
            else
            {
                LOG_I("CIntraNameProxy: Server: %s, address %s is bound.\n",
                      svc_name, char_url);
            }
        }
        CFdbParcelableBuilder builder(bound_list);
        send(NFdbBase::REQ_REGISTER_SERVICE, builder);
        // One name, one server; no servers can bind to the same name!
        break;
    }
}

void CIntraNameProxy::onReply(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    if (msg->isStatus())
    {
        if (msg->isError())
        {
            int32_t id;
            std::string reason;
            msg->decodeStatus(id, reason);
            LOG_I("CIntraNameProxy: status is received: msg code: %d, id: %d, reason: %s\n",
                    msg->code(), id, reason.c_str());
        }

        return;
    }

    switch (msg->code())
    {
        case NFdbBase::REQ_ALLOC_SERVICE_ADDRESS:
        {
            auto nsp_msg = castToMessage<CNSProxyMsg *>(msg_ref);
            bindAddress(msg, nsp_msg->mReqCtxId, nsp_msg->mReqEpId);
        }
        break;
        default:
        break;
    }
}

void CIntraNameProxy::onConnectTimer(CMethodLoopTimer<CIntraNameProxy> *timer)
{
#if 0
    LOG_E("CIntraNameProxy: Reconnecting to name server...\n");
#endif
    if (mEnableReconnectToNS)
    {
        connectToNameServer();
    }
}

void CIntraNameProxy::onOnline(const CFdbOnlineInfo &info)
{
    mConnectTimer.disable();
    
    CFdbMsgSubscribeList subscribe_list;
    addNotifyItem(subscribe_list, NFdbBase::NTF_HOST_INFO);
    if (mNsWatchdogListener)
    {
        addNotifyItem(subscribe_list, NFdbBase::NTF_WATCHDOG);
    }
    subscribe(subscribe_list);
    
    queryServiceAddress();
}

void CIntraNameProxy::onOffline(const CFdbOnlineInfo &info)
{
    if (mEnableReconnectToNS)
    {
        mConnectTimer.fire();
    }
}

void CIntraNameProxy::registerHostNameReadyNotify(CBaseNotification<CHostNameReady> *notification)
{
    CBaseNotification<CHostNameReady>::Ptr ntf(notification);
    mNotificationCenter.subscribe(ntf);
}

class CRegisterWatchdogJob : public CBaseJob
{
public:
    CRegisterWatchdogJob(tNsWatchdogListenerFn &watchdog_listener)
        : CBaseJob(JOB_FORCE_RUN)
        , mWatchdogListener(watchdog_listener)
    {

    }
protected:
    void run(CBaseWorker *worker, Ptr &ref)
    {
        auto proxy = FDB_CONTEXT->getNameProxy();
        if (proxy)
        {
            proxy->doRegisterNsWatchdogListener(mWatchdogListener);
        }
    }
private:
    tNsWatchdogListenerFn mWatchdogListener;
};

void CIntraNameProxy::doRegisterNsWatchdogListener(tNsWatchdogListenerFn &watchdog_listener)
{
    mNsWatchdogListener = watchdog_listener;
    if (connected())
    {
        CFdbMsgSubscribeList subscribe_list;
        addNotifyItem(subscribe_list, NFdbBase::NTF_WATCHDOG);
        subscribe(subscribe_list);
    }
}

void CIntraNameProxy::registerNsWatchdogListener(tNsWatchdogListenerFn &watchdog_listener)
{
    if (watchdog_listener)
    {
        mContext->sendAsync(new CRegisterWatchdogJob(watchdog_listener));
    }
}

void CIntraNameProxy::validateUrl(NFdbBase::FdbMsgAddressList &msg_addr_list, CFdbSession *session)
{
    if (!session || msg_addr_list.address_list().pool().empty())
    {
        return;
    }
    
    // make sure 1) UDS and FDB_LOCAL_HOST is preferred
    //           2) FDB_IP_ALL_INTERFACE is replaced with peer address
    //           3) order of interface:
    //              UDS -> FDB_LOCAL_HOST -> identical to peer -> all interface (should be replaced) -> others

    CFdbParcelableArray<NFdbBase::FdbMsgAddressItem>::tPool &pool =
                                    msg_addr_list.address_list().vpool();
    CFdbParcelableArray<NFdbBase::FdbMsgAddressItem> ipc_candidates;
    CFdbParcelableArray<NFdbBase::FdbMsgAddressItem> localhost_candidates;
    CFdbParcelableArray<NFdbBase::FdbMsgAddressItem> all_if_candidates;
    CFdbParcelableArray<NFdbBase::FdbMsgAddressItem> fallback_candidates;
    for (auto it = pool.begin(); it != pool.end(); ++it)
    {
        if (it->address_type() == FDB_SOCKET_IPC)
        {
            auto item = ipc_candidates.Add();
            *item = *it;
        }
        else if (it->tcp_ipc_address() == FDB_LOCAL_HOST)
        {
            auto item = localhost_candidates.Add();
            *item = *it;
        }
        else if (it->tcp_ipc_address() == FDB_IP_ALL_INTERFACE)
        {
            auto item = all_if_candidates.Add();
            *item = *it;
            item->set_tcp_ipc_address(FDB_LOCAL_HOST);
            CBaseSocketFactory::buildUrl(item->tcp_ipc_url(), FDB_LOCAL_HOST,
                                         it->tcp_port(), it->is_secure());
        }
        else
        {
            auto item = fallback_candidates.Add();
            *item = *it;
        }
    }

    if (!ipc_candidates.empty())
    {
        msg_addr_list.address_list().vpool() = ipc_candidates.vpool();
    }
    else if (!localhost_candidates.empty())
    {
        msg_addr_list.address_list().vpool() = localhost_candidates.vpool();
    }
    else if (!all_if_candidates.empty())
    {
        msg_addr_list.address_list().vpool() = all_if_candidates.vpool();
    }
    else if (!fallback_candidates.empty())
    {
        msg_addr_list.address_list().vpool() = fallback_candidates.vpool();
    }
    else
    {
        LOG_E("CIntraNameProxy: unable to broadcast address for service %s!\n",
              msg_addr_list.service_name().c_str());
    }
}

class CConnectToServerJob : public CMethodJob<CIntraNameProxy>
{
public:
    CConnectToServerJob(CIntraNameProxy *object, bool is_init_response, FdbEndpointId_t ep_id)
        : CMethodJob<CIntraNameProxy>(object, &CIntraNameProxy::callConnectToServer, JOB_FORCE_RUN)
        , mIsInitResponse(is_init_response)
        , mReqEpId(ep_id)
    {}

    NFdbBase::FdbMsgAddressList mAddressList;
    bool mIsInitResponse;
    FdbEndpointId_t mReqEpId;
};

void CIntraNameProxy::callConnectToServer(CBaseWorker *worker,
            CMethodJob<CIntraNameProxy> *job, CBaseJob::Ptr &ref)
{
    auto the_job = fdb_dynamic_cast_if_available<CConnectToServerJob *>(job);
    auto *context = fdb_dynamic_cast_if_available<CFdbBaseContext *>(worker);
    doConnectToServer(context, the_job->mReqEpId, the_job->mAddressList, the_job->mIsInitResponse);
}

void CIntraNameProxy::connectToServer(CFdbMessage *msg, FdbContextId_t ctx_id, FdbEndpointId_t ep_id)
{
    auto session = msg->getSession();
    bool is_init_response = msg->isInitialResponse();
    // CIntraNameProxy should run at CFdbContext, not CFdbBaseContext
    auto default_context = fdb_dynamic_cast_if_available<CFdbContext *>(mContext);
    auto &container = default_context->getContexts().getContainer();
    for (auto it = container.begin(); it != container.end(); ++it)
    {
        if (fdbValidFdbId(ctx_id) && (ctx_id != it->first))
        {
            continue;
        }
        auto job = new CConnectToServerJob(this, is_init_response, ep_id);
        CFdbParcelableParser parser(job->mAddressList);
        if (!msg->deserialize(parser))
        {
            return;
        }

        validateUrl(job->mAddressList, session);
        it->second->sendAsyncEndeavor(job);
    }
}

class CBindAddressJob : public CMethodJob<CIntraNameProxy>
{
public:
    CBindAddressJob(CIntraNameProxy *object, bool force_rebind, FdbEndpointId_t ep_id)
        : CMethodJob<CIntraNameProxy>(object, &CIntraNameProxy::callBindAddress, JOB_FORCE_RUN)
        , mForceRebind(force_rebind)
        , mReqEpId(ep_id)
    {}

    NFdbBase::FdbMsgAddressList mAddressList;
    bool mForceRebind;
    FdbEndpointId_t mReqEpId;
};

void CIntraNameProxy::callBindAddress(CBaseWorker *worker,
            CMethodJob<CIntraNameProxy> *job, CBaseJob::Ptr &ref)
{
    auto the_job = fdb_dynamic_cast_if_available<CBindAddressJob *>(job);
    auto *context = fdb_dynamic_cast_if_available<CFdbBaseContext *>(worker);
    doBindAddress(context, the_job->mReqEpId, the_job->mAddressList, the_job->mForceRebind);
}

void CIntraNameProxy::bindAddress(CFdbMessage *msg, FdbContextId_t ctx_id, FdbEndpointId_t ep_id)
{
    bool force_rebind = fdbValidFdbId(ctx_id) ? true : false;
    // CIntraNameProxy should run at CFdbContext, not CFdbBaseContext
    auto default_context = fdb_dynamic_cast_if_available<CFdbContext *>(mContext);
    auto &container = default_context->getContexts().getContainer();
    for (auto it = container.begin(); it != container.end(); ++it)
    {
        if (fdbValidFdbId(ctx_id) && (ctx_id != it->first))
        {
            continue;
        }
        auto job = new CBindAddressJob(this, force_rebind, ep_id);
        CFdbParcelableParser parser(job->mAddressList);
        if (!msg->deserialize(parser))
        {
            return;
        }

        it->second->sendAsyncEndeavor(job);
    }
}

class CQueryServiceAddressJob : public CMethodJob<CIntraNameProxy>
{
public:
    CQueryServiceAddressJob(CIntraNameProxy *object)
        : CMethodJob<CIntraNameProxy>(object, &CIntraNameProxy::callQueryServiceAddress, JOB_FORCE_RUN)
    {}
};

void CIntraNameProxy::callQueryServiceAddress(CBaseWorker *worker,
            CMethodJob<CIntraNameProxy> *job, CBaseJob::Ptr &ref)
{
    auto *context = fdb_dynamic_cast_if_available<CFdbBaseContext *>(worker);
    auto &container = context->getEndpoints().getContainer();
    for (auto it = container.begin(); it != container.end(); ++it)
    {
        auto endpoint = it->second;
        endpoint->requestServiceAddress();
    }
}

void CIntraNameProxy::queryServiceAddress()
{
    // CIntraNameProxy should run at CFdbContext, not CFdbBaseContext
    auto default_context = fdb_dynamic_cast_if_available<CFdbContext *>(mContext);
    auto &container = default_context->getContexts().getContainer();
    for (auto it = container.begin(); it != container.end(); ++it)
    {
        it->second->sendAsyncEndeavor(new CQueryServiceAddressJob(this));
    }
}
}
}
