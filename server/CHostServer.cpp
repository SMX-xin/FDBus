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

#include "CHostServer.h"
#include <common_base/CFdbContext.h>
#include <common_base/CFdbMessage.h>
#include <common_base/CBaseSocketFactory.h>
#include <common_base/CFdbSession.h>
#include <security/CFdbusSecurityConfig.h>
#include <utils/CNsConfig.h>
#include <utils/Log.h>
#include "CFdbIfNameServer.h"

CHostServer::CHostServer()
    : CBaseServer(CNsConfig::getHostServerName())
    , mHeartBeatTimer(this)
{
    mHostSecurity.importSecurity();

    mMsgHdl.registerCallback(NFdbBase::REQ_REGISTER_LOCAL_HOST, &CHostServer::onRegisterLocalHostReq);
    mMsgHdl.registerCallback(NFdbBase::REQ_UNREGISTER_LOCAL_HOST, &CHostServer::onUnregisterLocalHostReq);
    mMsgHdl.registerCallback(NFdbBase::REQ_QUERY_HOST, &CHostServer::onQueryHostReq);
    mMsgHdl.registerCallback(NFdbBase::REQ_HEARTBEAT_OK, &CHostServer::onHeartbeatOk);
    mMsgHdl.registerCallback(NFdbBase::REQ_LOCAL_HOST_READY, &CHostServer::onLocalHostReady);
    mMsgHdl.registerCallback(NFdbBase::REQ_POST_LOCAL_SVC_ADDRESS, &CHostServer::onPostLocalSvcAddress);
    mMsgHdl.registerCallback(NFdbBase::REQ_POST_DOMAIN_SVC_ADDRESS, &CHostServer::onPostDomainSvcAddress);

    mSubscribeHdl.registerCallback(NFdbBase::NTF_HOST_ONLINE, &CHostServer::onHostOnlineReg);
    mHeartBeatTimer.attach(mContext, false);
}

CHostServer::~CHostServer()
{
}

void CHostServer::onSubscribe(CBaseJob::Ptr &msg_ref)
    {
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    const CFdbMsgSubscribeItem *sub_item;
    FDB_BEGIN_FOREACH_SIGNAL(msg, sub_item)
    {
        mSubscribeHdl.processMessage(this, msg_ref, sub_item, sub_item->msg_code());
    }
    FDB_END_FOREACH_SIGNAL()
}

void CHostServer::onInvoke(CBaseJob::Ptr &msg_ref)
{
    mMsgHdl.processMessage(this, msg_ref);
}

void CHostServer::onOffline(const CFdbOnlineInfo &info)
{
    auto it = mLocalHostTbl.find(info.mSid);
    if (it != mLocalHostTbl.end())
    {
        auto &host = it->second;
        LOG_I("CHostServer: host is dropped: name: %s, ip: %s, ns: %s\n", host.mHostName.c_str(),
                                                                          host.mIpAddress.c_str(),
                                                                          host.mNsUrl.c_str());
        broadcastSingleHost(info.mSid, false, host);
        mLocalHostTbl.erase(it);
        if (mLocalHostTbl.size() == 0)
        {
            mHeartBeatTimer.disable();
        }
    }
}

void CHostServer::onRegisterLocalHostReq(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    NFdbBase::FdbMsgHostAddress host_addr;
    CFdbParcelableParser parser(host_addr);
    if (!msg->deserialize(parser))
    {
        msg->status(msg_ref, NFdbBase::FDB_ST_MSG_DECODE_FAIL);
        return;
    }

    //TODO: check host cred and deny unauthorized host from being connected

    auto ip_addr = host_addr.ip_address().c_str();
    auto host_name = host_addr.host_name().c_str();
    if (host_addr.host_name().empty())
    {
        host_name = ip_addr;
    }

    auto &info = mLocalHostTbl[msg->session()];
    info.mHostName = host_name;
    info.mIpAddress = ip_addr;
    info.mHbCount = 0;
    info.mReady = false;
    info.mAuthorized = true;
    auto cred = mHostSecurity.getCred(host_name);
    if (cred && !cred->empty())
    {
        if (!host_addr.has_cred() || host_addr.cred().empty() ||
            cred->compare(host_addr.cred()))
        {
            info.mAuthorized = false;
        }
    }

    CFdbToken::allocateToken(info.mTokens);
    auto &addrs = host_addr.address_list();
    for (auto it = addrs.vpool().begin(); it != addrs.vpool().end(); ++it)
    {
        info.mAddressTbl.resize(info.mAddressTbl.size() + 1);
        auto &addr_desc = info.mAddressTbl.back();
        it->toSocketAddress(addr_desc);
    }

    updateLocalSvcTable(info, host_addr.export_svc_address());

    NFdbBase::FdbMsgHostRegisterAck ack;
    populateTokens(info.mTokens, ack);
    CFdbParcelableBuilder builder(ack);
    msg->reply(msg_ref, builder);

    if (mLocalHostTbl.size() == 1)
    {
        mHeartBeatTimer.enable();
    }
}

void CHostServer::onLocalHostReady(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);

    //TODO: check host cred and deny unauthorized host from being connected

    auto it = mLocalHostTbl.find(msg->session());
    if (it != mLocalHostTbl.end())
    {
        CLocalHostInfo &info = it->second;
        info.mReady = true;
        broadcastSingleHost(msg->session(), true, info);
    }
}

void CHostServer::populateFromHostInfo(tSvcAddrDescTbl &svc_addr_tbl,
                                       NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl)
{
    for (auto svc_it = svc_addr_tbl.begin(); svc_it != svc_addr_tbl.end(); ++svc_it)
    {
        auto &exported_addr = svc_it->second;
        auto export_addr_list = svc_address_tbl.add_svc_address_list();
        export_addr_list->set_service_name(svc_it->first);
        export_addr_list->set_endpoint_name(exported_addr.mEndpointName);
        export_addr_list->set_host_name(exported_addr.mHostName);
        export_addr_list->set_pid(0);
        export_addr_list->set_is_local(false);
        export_addr_list->populateTokens(exported_addr.mTokens);
    
        auto export_addr_item = export_addr_list->add_address_list();
        export_addr_item->fromSocketAddress(exported_addr.mAddress);
    }
}

void CHostServer::populateLocalHost(NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl)
{
    for (auto host_it = mLocalHostTbl.begin(); host_it != mLocalHostTbl.end(); ++host_it)
    {
        populateFromHostInfo(host_it->second.mSvcAddrTbl, svc_address_tbl);
    }
}

void CHostServer::populateExternalHost(NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl)
{
    for (auto host_it = mExternalHostTbl.begin(); host_it != mExternalHostTbl.end(); ++host_it)
    {
        populateFromHostInfo(host_it->second.mSvcAddrTbl, svc_address_tbl);
    }
}

bool CHostServer::populateToHostInfo(NFdbBase::FdbMsgAddressList &addr_list, CFdbSvcAddress &exported_addr)
{
    bool updated = false;
    for (auto addr_it = addr_list.address_list().vpool().begin();
         addr_it != addr_list.address_list().vpool().end(); ++addr_it)
    {
         auto &addr_item = *addr_it;
        if (exported_addr.mAddress.mUrl.compare(addr_item.tcp_ipc_url()) ||
            exported_addr.mUDPPort != addr_item.udp_port())
        {
            addr_item.toSocketAddress(exported_addr.mAddress);
            exported_addr.mEndpointName = addr_list.endpoint_name();
            exported_addr.mHostName = addr_list.host_name();
            exported_addr.mUDPPort = addr_item.udp_port();
            addr_list.dumpTokens(exported_addr.mTokens);
            updated = true;
            break; // Only one address is needed; skip others
        }
    }
    return updated;
}

void CHostServer::updateLocalSvcTable(CLocalHostInfo &host_info, NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl)
{
    bool local_svc_tbl_updated = false;
    auto &addr_tbl = svc_address_tbl.svc_address_list();
    for (auto svc_it = addr_tbl.vpool().begin(); svc_it != addr_tbl.vpool().end(); ++svc_it)
    {
        auto &addr_list = *svc_it;
        auto local_addr_it = host_info.mSvcAddrTbl.find(addr_list.service_name());
        if (local_addr_it == host_info.mSvcAddrTbl.end())
        {
            if (!addr_list.address_list().pool().empty())
            {
                auto &exported_addr = host_info.mSvcAddrTbl[addr_list.service_name()];
                local_svc_tbl_updated = populateToHostInfo(addr_list, exported_addr);
            }
        }
        else
        {
            if (addr_list.address_list().pool().empty())
            {
                host_info.mSvcAddrTbl.erase(local_addr_it);
                local_svc_tbl_updated = true;
            }
            else
            {
                auto &exported_addr = local_addr_it->second;
                local_svc_tbl_updated = populateToHostInfo(addr_list, exported_addr);
            }
        }
    }

    if (local_svc_tbl_updated)
    {
        { // broadcast to hosts inside the domain
        NFdbBase::FdbMsgExportSvcAddress svc_address_tbl;
        populateExternalHost(svc_address_tbl);
        CFdbParcelableBuilder builder(svc_address_tbl);
        broadcast(NFdbBase::NTF_EXPORT_SVC_ADDRESS_INTERNAL, builder);
        }
        { // broadcast to external hosts
        NFdbBase::FdbMsgExportSvcAddress svc_address_tbl;
        populateExternalHost(svc_address_tbl);
        populateLocalHost(svc_address_tbl);
        CFdbParcelableBuilder builder(svc_address_tbl);
        broadcast(NFdbBase::NTF_EXPORT_SVC_ADDRESS, builder);
        }
    }
}

void CHostServer::onPostLocalSvcAddress(CBaseJob::Ptr &msg_ref)
{
    NFdbBase::FdbMsgExportSvcAddress svc_address_tbl;
    CFdbParcelableParser parser(svc_address_tbl);
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    if (!msg->deserialize(parser))
    {
        msg->status(msg_ref, NFdbBase::FDB_ST_MSG_DECODE_FAIL);
        return;
    }
    
    auto it = mLocalHostTbl.find(msg->session());
    if (it != mLocalHostTbl.end())
    {
        updateLocalSvcTable(it->second, svc_address_tbl);
    }
}

void CHostServer::onPostDomainSvcAddress(CBaseJob::Ptr &msg_ref)
{
}

// give token from 'this_host' to 'that_host' so that 'that_host' can connect with 'this_host'
void CHostServer::addToken(const CLocalHostInfo &this_host,
                          const CLocalHostInfo &that_host,
                          NFdbBase::FdbMsgHostAddress &host_addr)
{
    int32_t security_level;
    if (that_host.mAuthorized)
    {
         security_level =  mHostSecurity.getSecurityLevel(this_host.mHostName.c_str(),
                                                          that_host.mHostName.c_str());
    }
    else
    {
        security_level = FDB_SECURITY_LEVEL_NONE;
    }

    const char *token = 0;
    if ((security_level >= 0) && (security_level < (int32_t)this_host.mTokens.size()))
    {
        token = this_host.mTokens[security_level].c_str();
    }
    host_addr.token_list().clear_tokens();
    if (token)
    {
        host_addr.token_list().add_tokens(token);
    }
}

NFdbBase::FdbMsgHostAddress *CHostServer::populateHostAddressList(
                                    NFdbBase::FdbMsgHostAddressList &addr_list, CLocalHostInfo &info)
{
    auto addr = addr_list.add_address_list();
    addr->set_host_name(info.mHostName);
    addr->set_ip_address(info.mIpAddress);
    for (auto it = info.mAddressTbl.begin(); it != info.mAddressTbl.end(); ++it)
    {
        auto host_addr = addr->add_address_list();
        host_addr->fromSocketAddress(*it);
    }
    return addr;
}

void CHostServer::broadcastSingleHost(FdbSessionId_t sid, bool online, CLocalHostInfo &info)
{
    if (online)
    {
        tSubscribedSessionSets sessions;
        getSubscribeTable(NFdbBase::NTF_HOST_ONLINE, 0, sessions);
        for (auto session_it = sessions.begin(); session_it != sessions.end(); ++session_it)
        {
            CFdbSession *session = *session_it;
            auto info_it = mLocalHostTbl.find(session->sid());
            CLocalHostInfo *that_info = 0;
            if (info_it != mLocalHostTbl.end())
            {
                that_info = &info_it->second;
                if ((that_info == &info) || !that_info->mReady)
                {
                    continue;
                }
            }

            NFdbBase::FdbMsgHostAddressList addr_list;
            auto addr = populateHostAddressList(addr_list, info);
            if (that_info)
            {
                addToken(info, *that_info, *addr);
            }
            CFdbParcelableBuilder builder(addr_list);
            broadcast(session->sid(), FDB_OBJECT_MAIN, NFdbBase::NTF_HOST_ONLINE, builder);
        }
    }
    else
    {
        NFdbBase::FdbMsgHostAddressList addr_list;
        populateHostAddressList(addr_list, info);
        CFdbParcelableBuilder builder(addr_list);
        broadcast(NFdbBase::NTF_HOST_ONLINE, builder);
    }
}

void CHostServer::onUnregisterLocalHostReq(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    NFdbBase::FdbMsgHostAddress host_addr;
    CFdbParcelableParser parser(host_addr);
    if (!msg->deserialize(parser))
    {
        msg->status(msg_ref, NFdbBase::FDB_ST_MSG_DECODE_FAIL);
        return;
    }
    auto ip_addr = host_addr.ip_address().c_str();

    for (auto it = mLocalHostTbl.begin(); it != mLocalHostTbl.end(); ++it)
    {
        if (it->second.mIpAddress == ip_addr)
        {
            CLocalHostInfo &info = it->second;
            LOG_I("CHostServer: host is unregistered: name: %s, ip: %s, ns: %s\n",
                    info.mHostName.c_str(), info.mIpAddress.c_str(), info.mNsUrl.c_str());
            broadcastSingleHost(msg->session(), false, info);
            mLocalHostTbl.erase(it);
            return;
        }
    }
    msg->status(msg_ref, NFdbBase::FDB_ST_NON_EXIST);
}

void CHostServer::onQueryHostReq(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    msg->status(msg_ref, NFdbBase::FDB_ST_NOT_IMPLEMENTED, "onQueryHostReq() is not implemented!");
}

void CHostServer::onHeartbeatOk(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    auto it = mLocalHostTbl.find(msg->session());

    if (it != mLocalHostTbl.end())
    {
        CLocalHostInfo &info = it->second;
        info.mHbCount = 0;
    }
}

void CHostServer::onHostOnlineReg(CBaseJob::Ptr &msg_ref, const CFdbMsgSubscribeItem *sub_item)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    NFdbBase::FdbMsgHostAddressList addr_list;
    auto session = msg->getSession();
    auto info_it = mLocalHostTbl.find(session->sid());
    CLocalHostInfo *that_info = 0;
    if (info_it != mLocalHostTbl.end())
    {
        that_info = &info_it->second;
    }
    for (auto it = mLocalHostTbl.begin(); it != mLocalHostTbl.end(); ++it)
    {
        auto &this_info = it->second;
        if ((&this_info == that_info) || !this_info.mReady)
        {
            continue;
        }
        auto addr = populateHostAddressList(addr_list, this_info);
        if (that_info)
        {
            addToken(this_info, *that_info, *addr);
        }
    }
    if (!addr_list.address_list().empty())
    {
        CFdbParcelableBuilder builder(addr_list);
        msg->broadcast(NFdbBase::NTF_HOST_ONLINE, builder);
    }
}

void CHostServer::broadcastHeartBeat(CMethodLoopTimer<CHostServer> *timer)
{
    for (auto it = mLocalHostTbl.begin(); it != mLocalHostTbl.end();)
    {
        auto the_it = it++;
        auto &info = the_it->second;
        if (++info.mHbCount >= CNsConfig::getHeartBeatRetryNr())
        {
            // will trigger offline callback which do everything for me.
            LOG_E("Host %s is kicked out due to HB!\n", info.mHostName.c_str());
            kickOut(the_it->first);
        }
    }
    broadcast(NFdbBase::NTF_HEART_BEAT);
}

void CHostServer::populateTokens(const CFdbToken::tTokenList &tokens,
                                 NFdbBase::FdbMsgHostRegisterAck &list)
{
    list.token_list().clear_tokens();
    for (CFdbToken::tTokenList::const_iterator it = tokens.begin(); it != tokens.end(); ++it)
    {
        list.token_list().add_tokens(*it);
    }
}

