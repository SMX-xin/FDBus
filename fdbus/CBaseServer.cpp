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

#include <common_base/CBaseServer.h>
#include <common_base/CFdbContext.h>
#include <common_base/CFdbSession.h>
#include <common_base/CBaseSocketFactory.h>
#include <utils/CFdbIfMessageHeader.h>
#include <server/CFdbIfNameServer.h>
#include <utils/Log.h>
#include "CFdbWatchdog.h"

CServerSocket::CServerSocket(CBaseServer *owner
                             , FdbSocketId_t skid
                             , CServerSocketImp *socket
                             , bool secure)
    : CBaseFdWatch(-1, POLLIN)
    , CFdbSessionContainer(skid, owner, socket, FDB_INET_PORT_INVALID, secure)
{
}

CServerSocket::~CServerSocket()
{
}

void CServerSocket::onInput()
{
    auto socket = fdb_dynamic_cast_if_available<CServerSocketImp *>(mSocket);
    CBaseSocket::CSocketParams params(
            (mSocket->getAddress().mType == FDB_SOCKET_IPC) ?
                mOwner->enableIpcBlockingMode() : mOwner->enableTcpBlockingMode(),
            mOwner->getKeepAliveInterval(),
            mOwner->getKeepAliveRetries(),
            mSecure ? mOwner->getSSLContext() : 0
        );
    auto sock_imp = socket->accept(params);
    if (sock_imp)
    {
        auto session = new CFdbSession(FDB_INVALID_ID, this, sock_imp);
        mOwner->registerSession(session);
        session->attach(worker());
        if (!mOwner->addConnectedSession(this, session))
        {
            delete session;
        }
    }
}

bool CServerSocket::bind(CBaseWorker *worker)
{
    auto socket = fdb_dynamic_cast_if_available<CServerSocketImp *>(mSocket);
    int32_t retries = FDB_ADDRESS_BIND_RETRY_NR;
    do
    {
        if (socket->bind())
        {
            break;
        }

        sysdep_sleep(FDB_ADDRESS_BIND_RETRY_INTERVAL);
    } while (--retries > 0);

    if (retries > 0)
    {
        descriptor(socket->getFd());
        attach(worker);
        return true;
    }
    return false;
}

CBaseServer::CBaseServer(const char *name, CBaseWorker *worker, CFdbBaseContext *context)
    : CBaseEndpoint(name, worker, context, FDB_OBJECT_ROLE_SERVER)
{
}

CBaseServer::~CBaseServer()
{
}

class CBindServerJob : public CMethodJob<CBaseServer>
{
public:
    CBindServerJob(CBaseServer *server, M method, FdbSocketId_t &skid, const char *url)
        : CMethodJob<CBaseServer>(server, method, JOB_FORCE_RUN)
        , mSkId(skid)
    {
        if (url)
        {
            mUrl = url;
        }
    }
    FdbSocketId_t &mSkId;
    std::string mUrl;
};
FdbSocketId_t CBaseServer::bind(const char *url)
{
    FdbSocketId_t skid = FDB_INVALID_ID;
    mContext->sendSyncEndeavor(
        new CBindServerJob(this, &CBaseServer::cbBind, skid, url), 0, true);
    return skid;
}

void CBaseServer::cbBind(CBaseWorker *worker, CMethodJob<CBaseServer> *job, CBaseJob::Ptr &ref)
{
    auto the_job = fdb_dynamic_cast_if_available<CBindServerJob *>(job);
    if (!the_job)
    {
        return;
    }
    enableMigrate(true);

    std::string svc_url;
    const char *url;
    if (the_job->mUrl.empty())
    {
        getDefaultSvcUrl(svc_url);
        url = svc_url.c_str();
    }
    else
    {
        url = the_job->mUrl.c_str();
    }
    auto sk = doBind(url);
    if (sk)
    {
        the_job->mSkId = sk->skid();
    }
    else
    {
        the_job->mSkId = FDB_INVALID_ID;
    }
}


CServerSocket *CBaseServer::doBind(const char *url, int32_t udp_port)
{
    CFdbSocketAddr addr;
    EFdbSocketType skt_type;
    const char *server_name;

    if (url)
    {
        if (!CBaseSocketFactory::parseUrl(url, addr))
        {
            return 0;
        }
        skt_type = addr.mType;
        server_name = addr.mAddr.c_str();
    }
    else
    {
        skt_type = FDB_SOCKET_SVC;
        server_name = 0;
    }

    if (skt_type == FDB_SOCKET_SVC)
    {
        mApiSecurity.importSecLevel(server_name);
        requestServiceAddress(server_name);
        return 0;
    }

    if ((addr.mType != FDB_SOCKET_IPC) && addr.mSecure && !TCPSecureEnabled())
    {
        LOG_I("CBaseServer: unable to connect to %s since security is not enabled!\n", url);
        return 0;
    }

    auto session = bound(addr);
    if (session) /* If the address is already bound, do nothing */
    {
        return fdb_dynamic_cast_if_available<CServerSocket *>(session->container());
    }

    auto server_imp = CBaseSocketFactory::createServerSocket(addr);
    if (server_imp)
    {
        FdbSocketId_t skid = allocateEntityId();
        auto sk = new CServerSocket(this, skid, server_imp, addr.mSecure);
        addSocket(sk);
        sk->bindUDPSocket(0, udp_port);

        if (sk->bind(mContext))
        {
            return sk;
        }
        else
        {
            delete sk;
        }
    }
    return 0;
}

class CUnbindServerJob : public CMethodJob<CBaseServer>
{
public:
    CUnbindServerJob(CBaseServer *server, M method, FdbSocketId_t &skid)
        : CMethodJob<CBaseServer>(server, method, JOB_FORCE_RUN)
        , mSkId(skid)
    {}
    FdbSocketId_t mSkId;
};

void CBaseServer::cbUnbind(CBaseWorker *worker, CMethodJob<CBaseServer> *job, CBaseJob::Ptr &ref)
{
    auto the_job = fdb_dynamic_cast_if_available<CUnbindServerJob *>(job);
    if (!the_job)
    {
        return;
    }

    doUnbind(the_job->mSkId);
    if (!fdbValidFdbId(the_job->mSkId))
    {
        releaseServiceAddress();
        enableMigrate(false);
        // From now on, there will be no jobs migrated to worker thread. Applying a
        // flush to worker thread to ensure no one refers to the object.
    }
}

void CBaseServer::doUnbind(FdbSocketId_t skid)
{
    deleteSocket(skid);
}

void CBaseServer::unbind(FdbSocketId_t skid)
{
    mContext->sendSyncEndeavor(
            new CUnbindServerJob(this, &CBaseServer::cbUnbind, skid), 0, true);
}

void CBaseServer::onSidebandInvoke(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    switch (msg->code())
    {
        case FDB_SIDEBAND_AUTH:
        {
            NFdbBase::FdbAuthentication authen;
            CFdbParcelableParser parser(authen);
            if (!msg->deserialize(parser))
            {
                msg->status(msg_ref, NFdbBase::FDB_ST_MSG_DECODE_FAIL);
                return;
            }

            auto s = getSession(msg->session());
            if (!s)
            {
                return;
            }
            
            int32_t security_level = FDB_SECURITY_LEVEL_NONE;
            auto token = "";
            if (authen.has_token_list() && !authen.token_list().tokens().empty())
            {
                const auto &tokens = authen.token_list().tokens();
                // only use the first token in case more than 1 tokens are received
                token = tokens.pool().begin()->c_str();
                security_level = checkSecurityLevel(token);
            }

            auto tbl = s->container()->mConnectedSessionTable;
            for (auto session_it = tbl.begin(); session_it != tbl.end(); ++session_it)
            {
                auto session = *session_it;
                if (!session->token().compare(token))
                {
                    // update security level and token
                    session->securityLevel(security_level);
                    session->token(token);
                    LOG_I("CBaseServer: security is set: session: %d, level: %d.\n",
                            session->sid(), security_level);
                }
            }
        }
        break;
        case FDB_SIDEBAND_QUERY_CLIENT:
        {
            NFdbBase::FdbMsgClientTable clt_tbl;
            clt_tbl.set_endpoint_name(name().c_str());
            clt_tbl.set_server_name(nsName().c_str());
            auto &containers = getContainer();
            for (auto socket_it = containers.begin(); socket_it != containers.end(); ++socket_it)
            {
                auto container = socket_it->second;
                if (!container->mConnectedSessionTable.empty())
                {
                    // get a snapshot of the table to avoid modification of the table in callback
                    auto tbl = container->mConnectedSessionTable;
                    for (auto session_it = tbl.begin(); session_it != tbl.end(); ++session_it)
                    {
                        auto session = *session_it;
                        CFdbSessionInfo sinfo;
                        session->getSessionInfo(sinfo);
                        auto cinfo = clt_tbl.add_client_tbl();
                        cinfo->set_peer_name(session->senderName().c_str());
                        std::string addr;
                        if (sinfo.mContainerSocket.mAddress->mType == FDB_SOCKET_IPC)
                        {
                            addr = sinfo.mContainerSocket.mAddress->mAddr.c_str();
                        }
                        else
                        {
                            addr = sinfo.mConn->mPeerIp + ":" +
                                   std::to_string(sinfo.mConn->mPeerPort);
                        }
                        cinfo->set_peer_address(addr.c_str());
                        cinfo->set_security_level(session->securityLevel());

                        int32_t peer_udp_port;
                        container->getUDPDestAddr(peer_udp_port);
                        cinfo->set_udp_port(peer_udp_port);
                        int32_t dog_status = mWatchdog ?
                                    mWatchdog->queryDog(session) : NFdbBase::FDB_DOG_ST_NON_EXIST;
                        cinfo->set_dog_status((NFdbBase::FdbMsgDogStatus)dog_status);
                        cinfo->set_pid(session->pid());

                        auto &session_tcp_tx_statics = session->getStatistics().mTx;
                        auto &msg_tcp_tx_statics = cinfo->tcp_tx_statistics();
                        msg_tcp_tx_statics.mRequest = session_tcp_tx_statics.mRequest;
                        msg_tcp_tx_statics.mReply = session_tcp_tx_statics.mReply;
                        msg_tcp_tx_statics.mBroadcast = session_tcp_tx_statics.mBroadcast;
                        msg_tcp_tx_statics.mPublish = session_tcp_tx_statics.mPublish;

                        auto &session_tcp_rx_statics = session->getStatistics().mRx;
                        auto &msg_tcp_rx_statics = cinfo->tcp_rx_statistics();
                        msg_tcp_rx_statics.mRequest = session_tcp_rx_statics.mRequest;
                        msg_tcp_rx_statics.mReply = session_tcp_rx_statics.mReply;
                        msg_tcp_rx_statics.mBroadcast = session_tcp_rx_statics.mBroadcast;
                        msg_tcp_rx_statics.mPublish = session_tcp_rx_statics.mPublish;

                        cinfo->qos(session->qos());
                    }
                }
            }
            CFdbParcelableBuilder builder(clt_tbl);
            msg->replySideband(msg_ref, builder);
        }
        break;
        default:
            CBaseEndpoint::onSidebandInvoke(msg_ref);
        break;
    }
}

void CBaseServer::prepareDestroy()
{
    unbind();
    CBaseEndpoint::prepareDestroy();
}

