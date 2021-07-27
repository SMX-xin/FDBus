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

#include <vector>
#include "CIntraHostProxy.h"
#include "CInterNameProxy.h"
#include <common_base/CFdbContext.h>
#include "CNameServer.h"
#include "CFdbIfNameServer.h"
#include <utils/Log.h>
#include <common_base/CBaseSocketFactory.h>
#include <common_base/CFdbSession.h>
#include <algorithm>

#define FDB_HOST_NAME_MAX 1024

class CQueryExportableServiceMsg : public CFdbMessage
{
public:
    CQueryExportableServiceMsg(FdbMsgCode_t code, CBaseJob::Ptr &req)
        : CFdbMessage(code)
        , mReq(req)
    {}
    CBaseJob::Ptr mReq;
protected:
    void onAsyncError(Ptr &ref, NFdbBase::FdbMsgStatusCode code, const char *reason)
    {
        auto reply_msg = castToMessage<CFdbMessage *>(mReq);
        reply_msg->status(mReq, code, reason);
    }
};

CIntraHostProxy::CIntraHostProxy(CNameServer *ns, const char *host_name)
    : mNameServer(ns)
{
    if (host_name)
    {
        mHostName = host_name;
    }
    else
    {
        char buffer[FDB_HOST_NAME_MAX];
        sysdep_gethostname(buffer, FDB_HOST_NAME_MAX);
        buffer[FDB_HOST_NAME_MAX - 1] = '\0';
        mHostName = buffer;
    }
    mName = mHostName;
}

void CIntraHostProxy::isolate(tNameProxyTbl::iterator &it)
{
    auto ns_proxy = it->second;
    ns_proxy->doDisconnect();
    LOG_E("CIntraHostProxy: Disconnected to NS of host %s.\n", ns_proxy->getHostIp().c_str());
    // eventually call deleteNameProxy()
    delete ns_proxy;
}

void CIntraHostProxy::isolate()
{
    for (auto it = mNameProxyTbl.begin(); it != mNameProxyTbl.end();)
    {
        auto the_it = it;
        ++it;
        isolate(the_it);
    }
}

CIntraHostProxy::~CIntraHostProxy()
{
    isolate();
    doDisconnect();
}

void CIntraHostProxy::onOnline(const CFdbOnlineInfo &info)
{
    CBaseHostProxy::onOnline(info);
    if (mSelfIp.empty())
    {
        auto session = getSession(info.mSid);
        session->hostIp(mSelfIp);
    }

    mNameServer->onHostOnline(true);
    hostOnline();

    LOG_I("CIntraHostProxy: connected to host server: %s\n.", mHostUrl.c_str());
}

void CIntraHostProxy::onOffline(const CFdbOnlineInfo &info)
{
    mNameServer->onHostOnline(false);
    
    NFdbBase::FdbMsgHostAddressList host_list;
    getHostTbl(host_list, getSession(info.mSid));
    CFdbParcelableBuilder builder(host_list);
    mNameServer->broadcast(NFdbBase::NTF_HOST_ONLINE_LOCAL, builder);

    LOG_E("CIntraHostProxy: Name Proxy: Fail to connect address: %s. Reconnecting...\n",
            mHostUrl.c_str());
    CBaseHostProxy::onOffline(info);
}

void CIntraHostProxy::onReply(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    if (msg->isStatus())
    {
        int32_t id;
        std::string reason;
        msg->decodeStatus(id, reason);
        LOG_I("CIntraHostProxy: onReply(): status is received: msg code: %d, id: %d, reason: %s\n",
              msg->code(), id, reason.c_str());
        if (msg->code() == NFdbBase::REQ_HS_QUERY_EXPORTABLE_SERVICE)
        {
            auto query_msg = castToMessage<CQueryExportableServiceMsg *>(msg_ref);
            auto reply_msg = castToMessage<CFdbMessage *>(query_msg->mReq);
            reply_msg->status(query_msg->mReq, id, reason.c_str());
        }
        return;
    }

    switch (msg->code())
    {
        case NFdbBase::REQ_REGISTER_LOCAL_HOST:
        {
            NFdbBase::FdbMsgHostRegisterAck ack;
            CFdbParcelableParser parser(ack);
            if (!msg->deserialize(parser))
            {
                return;
            }
            if (ack.has_token_list() && mNameServer->importTokens(ack.token_list().tokens()))
            {
                mNameServer->updateSecurityLevel();
                LOG_I("CIntraHostProxy: tokens of name server is updated.\n");
            }

            const char *host_ip;
            if (mSelfIp.empty() || (mSelfIp == FDB_LOCAL_HOST))
            {
                host_ip = FDB_IP_ALL_INTERFACE;
            }
            else
            {
                host_ip = mSelfIp.c_str();
            }
            NFdbBase::FdbMsgHostAddress host_addr;
            host_addr.set_ip_address(host_ip);
            host_addr.set_host_name(hostName());
            // The interface connecting to host server takes precedence
            mNameServer->populateNsAddrList(host_addr, host_ip);
            if (host_addr.address_list().pool().empty())
            {   // otherwise fallback to other interfaces
                mNameServer->populateNsAddrList(host_addr);
            }
            mNameServer->populateExportAddrList(host_addr.export_svc_address());

            CFdbParcelableBuilder builder(host_addr);
            send(NFdbBase::REQ_LOCAL_HOST_READY, builder);
            // The subscription of NTF_HOST_ONLINE shall be placed after REQ_LOCAL_HOST_READY
            // otherwise mHostTbl.find(session->sid()) in CHostServer::onHostOnlineReg()
            // fails
            {
                CFdbMsgSubscribeList subscribe_list;
                addNotifyItem(subscribe_list, NFdbBase::NTF_HOST_ONLINE);
                addNotifyItem(subscribe_list, NFdbBase::NTF_EXPORT_SVC_ADDRESS_INTERNAL);
                subscribe(subscribe_list, 0);
            }
        }
        break;
        case NFdbBase::REQ_HS_QUERY_EXPORTABLE_SERVICE:
        {
            auto query_msg = castToMessage<CQueryExportableServiceMsg *>(msg_ref);
            auto reply_msg = castToMessage<CFdbMessage *>(query_msg->mReq);
            reply_msg->reply(query_msg->mReq, query_msg->getPayloadBuffer(), query_msg->getPayloadSize());
        }
        break;
        default:
        break;
    }
}

void CIntraHostProxy::broadcastOneExtService(CFdbSvcAddress &exported_addr, bool remove,
                                             FdbMsgCode_t msg_code, CFdbMessage *msg)
{
    if (mNameServer->isLocalService(exported_addr))
    {   // if the service is a local one (local service exporting external address),
        // do not broadcast internally
        return;
    }
    NFdbBase::FdbMsgAddressList addr_list;
    CSvcAddrUtils::populateFromHostInfo(exported_addr, addr_list, remove);
    CFdbToken::tTokenList tokens;
    addr_list.dumpTokens(tokens);
    addr_list.token_list().clear_tokens();
    // TODO if more than one addresses are exported by service, it is not possible
    // to broadcast all of them to clients. Usually a client only connects to
    // the service via single address (or two: one normal and one secure). Thereby
    // we should only keep one in the address list.
    if (msg)
    {
        if (msg_code == NFdbBase::NTF_SERVICE_ONLINE)
        {
            mNameServer->broadcastSvcAddrLocal(tokens, addr_list, msg);
        }
        else
        {
            CFdbParcelableBuilder builder(addr_list);
            msg->broadcast(msg_code, builder, exported_addr.mSvcName.c_str());
        }
    }
    else
    {
        if (msg_code == NFdbBase::NTF_SERVICE_ONLINE)
        {
            mNameServer->broadcastSvcAddrLocal(tokens, addr_list);
        }
        else
        {
            CFdbParcelableBuilder builder(addr_list);
            mNameServer->broadcast(msg_code, builder, exported_addr.mSvcName.c_str());
        }
    }
}

void CIntraHostProxy::broadcastExternalService(tSvcAddrDescTbl &svc_addr_tbl, bool remove, 
                                    FdbMsgCode_t msg_code, const char *svc_name, CFdbMessage *msg)
{
    if (svc_name && (svc_name[0] != '\0'))
    {
        auto it = svc_addr_tbl.find(svc_name);
        if (it != svc_addr_tbl.end())
        {
            broadcastOneExtService(it->second, remove, msg_code, msg);
        }
    }
    else
    {
        for (auto it = svc_addr_tbl.begin(); it != svc_addr_tbl.end(); ++it)
        {
            broadcastOneExtService(it->second, remove, msg_code, msg);
        }
    }
}

void CIntraHostProxy::broadcastExternalService(bool remove, FdbMsgCode_t msg_code, const char *svc_name,
                                              CFdbMessage *msg)
{
    broadcastExternalService(mSvcAddrTbl, remove, msg_code, svc_name, msg);
}

void CIntraHostProxy::onBroadcast(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    if (msg->isStatus())
    {
        int32_t id;
        std::string reason;
        msg->decodeStatus(id, reason);
        LOG_I("CIntraHostProxy: onBroadcast(): status is received: msg code: %d, id: %d, reason: %s\n", msg->code(), id, reason.c_str());
        return;
    }

    switch (msg->code())
    {
        case NFdbBase::NTF_HOST_ONLINE:
        {
            onHostOnlineNotify(msg);
            break;
        }
        case NFdbBase::NTF_EXPORT_SVC_ADDRESS_INTERNAL:
        {
            NFdbBase::FdbMsgExportableSvcAddress svc_address_tbl;
            CFdbParcelableParser parser(svc_address_tbl);
            if (!msg->deserialize(parser))
            {
                return;
            }
            tSvcAddrDescTbl added_svc_tbl;
            tSvcAddrDescTbl removed_svc_tbl;
            CSvcAddrUtils::compareSvcTable(svc_address_tbl, mSvcAddrTbl, added_svc_tbl, removed_svc_tbl);

            LOG_I("CIntraHostProxy: public service table is updated. New service:\n");
            CSvcAddrUtils::printExternalSvcTbl(added_svc_tbl, "    ");
            LOG_I("Removed service:\n");
            CSvcAddrUtils::printExternalSvcTbl(removed_svc_tbl, "    ");

            broadcastExternalService(added_svc_tbl, false, NFdbBase::NTF_SERVICE_ONLINE);
            broadcastExternalService(removed_svc_tbl, true, NFdbBase::NTF_SERVICE_ONLINE);
            broadcastExternalService(added_svc_tbl, false, NFdbBase::NTF_SERVICE_ONLINE_MONITOR);
            broadcastExternalService(removed_svc_tbl, true, NFdbBase::NTF_SERVICE_ONLINE_MONITOR);

            mSvcAddrTbl.clear();
            CSvcAddrUtils::populateToHostInfo(svc_address_tbl, mSvcAddrTbl);
            break;
        }
        default:
            CBaseHostProxy::onBroadcast(msg_ref);
        break;
    }
}

bool CIntraHostProxy::getNsAddress(NFdbBase::FdbMsgHostAddress &host_addr, CFdbSession *session,
                              std::string &ns_ip, std::string &ns_url)
{
    const char *best_secure_url = 0;
    const char *best_secure_ip = 0;

    const char *best_insecure_url = 0;
    const char *best_insecure_ip = 0;

    const char *fallback_secure_url = 0;
    const char *fallback_secure_ip = 0;

    const char *fallback_insecure_url = 0;
    const char *fallback_insecure_ip = 0;

    std::string all_interface_secure_url;
    const char *all_interface_secure_ip = 0;

    std::string all_interface_insecure_url;
    const char *all_interface_insecure_ip = 0;

    std::string peer_ip;

    session->peerIp(peer_ip);
    auto &addrs = host_addr.address_list();
    for (auto it = addrs.vpool().begin(); it != addrs.vpool().end(); ++it)
    {
        if (it->tcp_ipc_address() == FDB_LOCAL_HOST)
        {
            continue;
        }
        if ((it->tcp_ipc_address() == FDB_IP_ALL_INTERFACE) && !peer_ip.empty())
        {
            if (it->is_secure())
            {
                if (all_interface_secure_url.empty())
                {
                    all_interface_secure_ip = peer_ip.c_str();
                    CBaseSocketFactory::buildUrl(all_interface_secure_url, all_interface_secure_ip,
                                                 it->tcp_port(), true);
                }
            }
            else
            {
                if (all_interface_insecure_url.empty())
                {
                    all_interface_insecure_ip = peer_ip.c_str();
                    CBaseSocketFactory::buildUrl(all_interface_insecure_url, all_interface_insecure_ip,
                                                 it->tcp_port(), false);
                }
            }
        }
        else if (it->tcp_ipc_address() == host_addr.ip_address())
        {
            if (it->is_secure())
            {
                if (!best_secure_url)
                {
                    best_secure_ip = it->tcp_ipc_address().c_str();
                    best_secure_url = it->tcp_ipc_url().c_str();
                }
            }
            else
            {
                if (!best_insecure_url)
                {
                    best_insecure_ip = it->tcp_ipc_address().c_str();
                    best_insecure_url = it->tcp_ipc_url().c_str();
                }
            }
        }
        else
        {
            if (it->is_secure())
            {
                if (!fallback_secure_url)
                {
                    fallback_secure_ip = it->tcp_ipc_address().c_str();
                    fallback_secure_url = it->tcp_ipc_url().c_str();
                }
            }
            else
            {
                if (!fallback_insecure_url)
                {
                    fallback_insecure_ip = it->tcp_ipc_address().c_str();
                    fallback_insecure_url = it->tcp_ipc_url().c_str();
                }
            }
        }
    }

    const char *select_secure_ip = 0;
    const char *select_secure_url = 0;
    if (best_secure_url)
    {
        select_secure_ip = best_secure_ip;
        select_secure_url = best_secure_url;
    }
    else if (!all_interface_secure_url.empty())
    {
        select_secure_ip = all_interface_secure_ip;
        select_secure_url = all_interface_secure_url.c_str();
    }
    else
    {
        select_secure_ip = fallback_secure_ip;
        select_secure_url = fallback_secure_url;
    }

    const char *select_insecure_ip = 0;
    const char *select_insecure_url = 0;
    if (best_insecure_url)
    {
        select_insecure_ip = best_insecure_ip;
        select_insecure_url = best_insecure_url;
    }
    else if (!all_interface_insecure_url.empty())
    {
        select_insecure_ip = all_interface_insecure_ip;
        select_insecure_url = all_interface_insecure_url.c_str();
    }
    else
    {
        select_insecure_ip = fallback_insecure_ip;
        select_insecure_url = fallback_insecure_url;
    }

    const char *selected_ip = 0;
    const char *selected_url = 0;
    // connect with other name server with secure channel if enabled
    if (mNameServer->TCPSecureEnabled())
    {
        selected_ip = select_secure_ip;
        selected_url = select_secure_url;
        if (!selected_url)
        {
            selected_ip = select_insecure_ip;
            selected_url = select_insecure_url;
        }
    }
    else
    {
        selected_ip = select_insecure_ip;
        selected_url = select_insecure_url;
    }

    if (selected_ip && selected_url)
    {
        ns_ip = selected_ip;
        ns_url = selected_url;
        return true;
    }

    return false;
}

void CIntraHostProxy::onHostOnlineNotify(CFdbMessage *msg)
{
    NFdbBase::FdbMsgHostAddressList host_list;
    auto session = msg->getSession();
    if (!session)
    {
        return; //never happen!!!
    }
    CFdbParcelableParser parser(host_list);
    if (!msg->deserialize(parser))
    {
        return;
    }

    std::string host_ip;
    session->hostIp(host_ip);

    tFdbFilterSets registered_service_tbl;
    mNameServer->getSubscribeTable(NFdbBase::NTF_SERVICE_ONLINE, registered_service_tbl);
    tFdbFilterSets monitored_service_tbl;
    mNameServer->getSubscribeTable(NFdbBase::NTF_SERVICE_ONLINE_MONITOR, monitored_service_tbl);
    CFdbParcelableBuilder builder(host_list);
    mNameServer->broadcast(NFdbBase::NTF_HOST_ONLINE_LOCAL, builder);
    auto &addr_list = host_list.address_list();
    std::vector<std::string> online_host_list;
    for (auto it = addr_list.vpool().begin(); it != addr_list.vpool().end(); ++it)
    {
        auto &addr = *it;

        std::string ns_ip;
        std::string ns_url;
        if (!getNsAddress(addr, session, ns_ip, ns_url))
        {
            LOG_E("CIntraHostProxy: unable to obtain url of name server for host %s!\n", addr.host_name().c_str());
            continue;
        }

        if ((ns_ip == host_ip) || (addr.host_name() == mHostName) ||
                (ns_ip == FDB_LOCAL_HOST) || (ns_ip == FDB_IP_ALL_INTERFACE))
        {   // don't connect to self.
            continue;
        }

        auto np_it = mNameProxyTbl.find(ns_ip);
        if (addr.address_list().pool().empty())
        {
            if (np_it != mNameProxyTbl.end())
            {
                mNameServer->notifyRemoteNameServerDrop(np_it->second->getHostName().c_str());
                delete np_it->second;
            }
        }
        else
        {
            online_host_list.push_back(ns_ip);
            if (np_it == mNameProxyTbl.end())
            {
                auto proxy = new CInterNameProxy(this, ns_ip, ns_url, addr.host_name());
                if (mNameServer->TCPSecureEnabled())
                {   // TODO: enable secure channel of proxy here!
                }
                proxy->enableReconnect(true);
                proxy->autoRemove(true);
                // The token will be sent to peer name server to determine priority of this
                // host. Token between CInterNameProxy and CNameServer is not used to check
                // priority of method call from CInterNameProxy to CNameServer. Actually it
                // is used to check priority of the host. For details please refers to 
                // CNameServer::populateTokensRemote()
                if (addr.has_token_list())
                {
                    proxy->importTokens(addr.token_list().tokens());
                }
                if (proxy->connectToNameServer())
                {
                    LOG_I("CIntraHostProxy: name server %s is connected.\n", ns_url.c_str());
                    mNameProxyTbl[ns_ip] = proxy;
                    for (auto filter_it = registered_service_tbl.begin();
                                filter_it != registered_service_tbl.end(); ++filter_it)
                    {
                        proxy->addServiceListener(filter_it->c_str());
                    }
                    for (auto filter_it = monitored_service_tbl.begin();
                                filter_it != monitored_service_tbl.end(); ++filter_it)
                    {
                        proxy->addServiceMonitorListener(filter_it->c_str());
                    }
                }
                else
                {
                    delete proxy;
                }
            }
        }
    }

    if (msg->isInitialResponse() && !online_host_list.empty())
    {
        for (auto np_it = mNameProxyTbl.begin(); np_it != mNameProxyTbl.end();)
        {
            auto the_np_it = np_it;
            ++np_it;
            auto proxy = the_np_it->second;
            if (std::find(online_host_list.begin(), online_host_list.end(), proxy->getHostIp()) ==
                    online_host_list.end())
            {
                isolate(the_np_it);
            }
        }
    }
}

void CIntraHostProxy::hostOnline(FdbMsgCode_t code)
{
    const char *host_ip;
    if (mSelfIp.empty() || (mSelfIp == FDB_LOCAL_HOST))
    {
        host_ip = FDB_IP_ALL_INTERFACE;
    }
    else
    {
        host_ip = mSelfIp.c_str();
    }

    NFdbBase::FdbMsgHostRegisterReq host_req;
    host_req.set_ip_address(host_ip);
    host_req.set_host_name(hostName());
    // TODO: set cred!!!
    CFdbParcelableBuilder builder(host_req);
    invoke(code, builder);
}

void CIntraHostProxy::hostOnline()
{
    hostOnline(NFdbBase::REQ_REGISTER_LOCAL_HOST);
}

void CIntraHostProxy::hostOffline()
{
    hostOnline(NFdbBase::REQ_UNREGISTER_LOCAL_HOST);
}

void CIntraHostProxy::forwardServiceListener(FdbMsgCode_t msg_code
                                      , const char *service_name
                                      , CBaseJob::Ptr &msg_ref)
{
    for (auto it = mNameProxyTbl.begin(); it != mNameProxyTbl.end(); ++it)
    {
        if (FDB_IP_ALL_INTERFACE == it->first)
        {
            continue;
        }
        auto ns_proxy = it->second;
        if (msg_code == NFdbBase::NTF_SERVICE_ONLINE_MONITOR)
        {
            ns_proxy->addServiceMonitorListener(service_name, msg_ref);
        }
        else
        {
            ns_proxy->addServiceListener(service_name, msg_ref);
        }
    }
}

void CIntraHostProxy::recallServiceListener(FdbMsgCode_t msg_code, const char *service_name)
{
    for (auto it = mNameProxyTbl.begin(); it != mNameProxyTbl.end(); ++it)
    {
        if (FDB_IP_ALL_INTERFACE == it->first)
        {
            continue;
        }
        auto ns_proxy = it->second;
        if (msg_code == NFdbBase::NTF_SERVICE_ONLINE_MONITOR)
        {
            ns_proxy->removeServiceMonitorListener(service_name);
        }
        else
        {
            ns_proxy->removeServiceListener(service_name);
        }
    }
}

void CIntraHostProxy::deleteNameProxy(CInterNameProxy *proxy)
{
    auto it = mNameProxyTbl.find(proxy->getHostIp());
    if (it != mNameProxyTbl.end())
    {
        mNameServer->notifyRemoteNameServerDrop(it->second->getHostName().c_str());
        mNameProxyTbl.erase(it);
    }
}

void CIntraHostProxy::queryServiceReq(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    auto session = msg->getSession();
    if (mNameProxyTbl.empty())
    {
        NFdbBase::FdbMsgServiceTable svc_tbl;
        mNameServer->populateServerTable(session, svc_tbl, true);
        CFdbParcelableBuilder builder(svc_tbl);
        msg->reply(msg_ref, builder);
        return;
    }
    
    auto pending_tbl = new CQueryServiceMsg::tPendingReqTbl;
    auto svc_tbl = new NFdbBase::FdbMsgServiceTable;
    mNameServer->populateServerTable(session, *svc_tbl, true);
    for (auto np_it = mNameProxyTbl.begin(); np_it != mNameProxyTbl.end(); ++np_it)
    {
        pending_tbl->push_back(np_it->first);
    }
    for (auto np_it = mNameProxyTbl.begin(); np_it != mNameProxyTbl.end(); ++np_it)
    {
        auto req = new CQueryServiceMsg(pending_tbl, svc_tbl, msg_ref, np_it->first, this);
        np_it->second->queryServiceTbl(req);
    }
}

void CIntraHostProxy::finalizeServiceQuery(NFdbBase::FdbMsgServiceTable *svc_tbl, CQueryServiceMsg *query)
{
    if (svc_tbl)
    {
        const auto &src_pool = svc_tbl->service_tbl().pool();
        auto &dst_pool = query->mSvcTbl->service_tbl().vpool();
        dst_pool.insert(dst_pool.end(), src_pool.begin(), src_pool.end());
    }
    fdb_remove_value_from_container(*(query->mPendingReqTbl), query->mHostIp);
    
    for (auto it = query->mPendingReqTbl->begin(); it != query->mPendingReqTbl->end();)
    {
        auto the_it = it;
        ++it;
        if (mNameProxyTbl.find(*the_it) == mNameProxyTbl.end())
        {
            query->mPendingReqTbl->erase(the_it);
        }
    }

    if (query->mPendingReqTbl->empty())
    {
        auto msg = castToMessage<CFdbMessage *>(query->mReq);
        CFdbParcelableBuilder builder(*query->mSvcTbl);
        msg->reply(query->mReq, builder);
        delete query->mPendingReqTbl;
        delete query->mSvcTbl;
    }
}

void CIntraHostProxy::getHostTbl(NFdbBase::FdbMsgHostAddressList &host_tbl, CFdbSession *session)
{
    for (auto it = mNameProxyTbl.begin(); it != mNameProxyTbl.end(); ++it)
    {
        auto addr = host_tbl.add_address_list();
        addr->set_ip_address(it->second->getHostIp());
        addr->set_host_name(it->second->getHostName());
        CFdbSocketAddr ns_addr;
        CBaseSocketFactory::parseUrl(it->second->getNsUrl().c_str(), ns_addr);
        auto host_addr = addr->add_address_list();
        host_addr->fromSocketAddress(ns_addr);
        host_addr->set_udp_port(FDB_INET_PORT_INVALID);
    }

    auto addr = host_tbl.add_address_list();
    std::string host_ip;
    if (!session->hostIp(host_ip))
    {
        host_ip = FDB_IP_ALL_INTERFACE;
    }

    addr->set_ip_address(host_ip);
    addr->set_host_name(mHostName);
    mNameServer->populateNsAddrList(*addr, host_ip.c_str());
    if (addr->address_list().pool().empty())
    {   // otherwise fallback to other interfaces
        mNameServer->populateNsAddrList(*addr);
    }
}

void CIntraHostProxy::postSvcTable(NFdbBase::FdbMsgExportableSvcAddress &svc_address_tbl)
{
    CFdbParcelableBuilder builder(svc_address_tbl);
    send(NFdbBase::REQ_POST_LOCAL_SVC_ADDRESS, builder);
}

void CIntraHostProxy::dumpExportedSvcInfo(NFdbBase::FdbMsgExportableSvcAddress &svc_info_tbl)
{
    CSvcAddrUtils::populateFromHostInfo(mSvcAddrTbl, svc_info_tbl);
}

void CIntraHostProxy::queryExportableService(CBaseJob::Ptr &msg_ref)
{
    invoke(new CQueryExportableServiceMsg(NFdbBase::REQ_HS_QUERY_EXPORTABLE_SERVICE, msg_ref), 0, 0,
                                      FDB_QUERY_MAX_TIMEOUT);
}

