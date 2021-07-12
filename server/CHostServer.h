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

#ifndef _CHOSTSERVER_H_
#define _CHOSTSERVER_H_
#include <map>
#include <string>
#include <vector>
#include <common_base/CBaseServer.h>
#include <common_base/CMethodLoopTimer.h>
#include <utils/CNsConfig.h>
#include <security/CHostSecurityConfig.h>
#include <common_base/CFdbMsgDispatcher.h>

namespace NFdbBase {
    class FdbMsgHostRegisterAck;
    class FdbMsgHostAddress;
    class FdbMsgHostAddressList;
    class FdbMsgExportSvcAddress;
    class FdbMsgAddressList;
}
class CFdbMessage;
class CHostServer : public CBaseServer
{
public:
    CHostServer();
    ~CHostServer();

protected:
    void onSubscribe(CBaseJob::Ptr &msg_ref);
    void onInvoke(CBaseJob::Ptr &msg_ref);
    void onOffline(const CFdbOnlineInfo &info);
private:
    typedef std::list<CFdbSocketAddr> tHostAddressTbl;
    struct CFdbSvcAddress
    {
        CFdbSvcAddress()
            : mUDPPort(FDB_INET_PORT_INVALID)
        {}
        CFdbSocketAddr mAddress;
        std::string mEndpointName;
        std::string mHostName;
        int32_t mUDPPort;
        CFdbToken::tTokenList mTokens;
    };
    // mapping between service name and service address
    typedef std::map<std::string, CFdbSvcAddress> tSvcAddrDescTbl;
    struct CLocalHostInfo
    {
        std::string mHostName;
        std::string mIpAddress;
        tHostAddressTbl mAddressTbl;
        std::string mNsUrl;
        int32_t mHbCount;
        bool mReady;
        bool mAuthorized;
        CFdbToken::tTokenList mTokens;
        tSvcAddrDescTbl mSvcAddrTbl;
    };
    typedef std::map<FdbSessionId_t, CLocalHostInfo> tLocalHostTbl;
    struct CExternalHostInfo
    {
        int32_t mHbCount;
        tSvcAddrDescTbl mSvcAddrTbl;
    };
    typedef std::map<FdbSessionId_t, CExternalHostInfo> tExternalHostTbl;
    tLocalHostTbl mLocalHostTbl;
    tExternalHostTbl mExternalHostTbl;
    CFdbMessageHandle<CHostServer> mMsgHdl;
    CFdbSubscribeHandle<CHostServer> mSubscribeHdl;

    void onRegisterLocalHostReq(CBaseJob::Ptr &msg_ref);
    void onUnregisterLocalHostReq(CBaseJob::Ptr &msg_ref);
    void onQueryHostReq(CBaseJob::Ptr &msg_ref);
    void onHeartbeatOk(CBaseJob::Ptr &msg_ref);
    void onLocalHostReady(CBaseJob::Ptr &msg_ref);
    void onPostLocalSvcAddress(CBaseJob::Ptr &msg_ref);
    void onPostDomainSvcAddress(CBaseJob::Ptr &msg_ref);

    void onHostOnlineReg(CBaseJob::Ptr &msg_ref, const CFdbMsgSubscribeItem *sub_item);

    void broadcastSingleHost(FdbSessionId_t sid, bool online, CLocalHostInfo &info);

    class CHeartBeatTimer : public CMethodLoopTimer<CHostServer>
    {
    public:
        CHeartBeatTimer(CHostServer *proxy)
            : CMethodLoopTimer<CHostServer>(CNsConfig::getHeartBeatInterval(), true,
                                            proxy, &CHostServer::broadcastHeartBeat)
        {
        }
    };
    CHeartBeatTimer mHeartBeatTimer;
    void broadcastHeartBeat(CMethodLoopTimer<CHostServer> *timer);
    CHostSecurityConfig mHostSecurity;

    void populateTokens(const CFdbToken::tTokenList &tokens,
                        NFdbBase::FdbMsgHostRegisterAck &list);
    void addToken(const CLocalHostInfo &this_host, const CLocalHostInfo &that_host,
                    NFdbBase::FdbMsgHostAddress &host_addr);
    NFdbBase::FdbMsgHostAddress *populateHostAddressList(
                                    NFdbBase::FdbMsgHostAddressList &addr_list, CLocalHostInfo &info);
    void updateLocalSvcTable(CLocalHostInfo &host_info, NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl);
    void populateFromHostInfo(tSvcAddrDescTbl &svc_addr_tbl, NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl);
    bool populateToHostInfo(NFdbBase::FdbMsgAddressList &addr_list, CFdbSvcAddress &exported_addr);
    void populateLocalHost(NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl);
    void populateExternalHost(NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl);
};

#endif
