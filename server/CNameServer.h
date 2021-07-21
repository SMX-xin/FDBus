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

#ifndef _CNAMESERVER_H_
#define _CNAMESERVER_H_

#include <list>
#include <map>
#include <string>
#include <vector>
#include <common_base/CBaseServer.h>
#include <common_base/CSocketImp.h>
#include <security/CServerSecurityConfig.h>
#include <common_base/CFdbMsgDispatcher.h>
#include "CAddressAllocator.h"
#include "CSvcAddrUtils.h"

namespace NFdbBase {
    class FdbMsgServiceTable;
    class FdbMsgAddressList;
    class FdbMsgServiceInfo;
    class FdbMsgAddressItem;
    class FdbMsgHostAddress;
    class FdbMsgExportSvcAddress;
}
class CFdbMessage;
class CIntraHostProxy;
class CFdbSession;
class CNameServer : public CBaseServer
{
private:
#define INVALID_ALLOC_ID        (~0)
    struct CFdbAddressDesc
    {
        CFdbAddressDesc(bool pub = false)
            : mStatus(ADDR_FREE)
            , mUDPPort(FDB_INET_PORT_INVALID)
            , mRebindCount(0)
            , mIsPublic(pub)
        {
        }
        enum eAddressStatus
        {
            ADDR_FREE,
            ADDR_PENDING,
            ADDR_BOUND,
        };
        eAddressStatus mStatus;
        CFdbSocketAddr mAddress;
        // Actually it doesn't make sense to have UDP port for server
        int32_t mUDPPort;
        int32_t mRebindCount;
        bool mIsPublic;
    };

public:
    CNameServer();
    ~CNameServer();
    bool online(const char *hs_url = 0, const char *hs_name = 0,
                char **interface_ips = 0, uint32_t num_interface_ips = 0,
                char **interface_names = 0, uint32_t num_interface_names = 0);
    void getNsTCPUrl(std::string &ns_url, const char *ip_addr = 0);
    void populateServerTable(CFdbSession *session, NFdbBase::FdbMsgServiceTable &svc_tbl, bool is_local);

    void notifyRemoteNameServerDrop(const char *host_name);
    void onHostOnline(bool online);
    void populateNsAddrList(NFdbBase::FdbMsgHostAddress &host_address, const char *peer_addr = 0);
    void populateExportAddrList(NFdbBase::FdbMsgExportSvcAddress &export_svc_addr_list);
    bool isLocalService(CFdbSvcAddress &exported_addr);
protected:
    void onSubscribe(CBaseJob::Ptr &msg_ref);
    void onInvoke(CBaseJob::Ptr &msg_ref);
    void onOffline(const CFdbOnlineInfo &info);
    void onBark(CFdbSession * session);
private:
    typedef std::list<CFdbAddressDesc> tAddressDescTbl;
    struct CSvcRegistryEntry
    {
        CSvcRegistryEntry()
            : mSid(FDB_INVALID_ID)
            , mAllowTcpSecure(false)
            , mAllowTcpNormal(true)
        {}
        FdbSessionId_t mSid;
        tAddressDescTbl mAddrTbl;
        CFdbToken::tTokenList mTokens;
        bool mAllowTcpSecure;
        bool mAllowTcpNormal;
        std::string mEndpointName;
        std::string mSvcName;
    };
    struct CAllocatedAddress
    {
        CFdbSocketAddr mSocketAddr;
        bool mIsPublic;
    };
    typedef std::map<std::string, CSvcRegistryEntry> tRegistryTbl;
    typedef std::map<std::string, CTCPAddressAllocator> tTCPAllocatorTbl;
    typedef std::map<std::string, CUDPPortAllocator> tUDPAllocatorTbl;
    typedef std::vector<CAllocatedAddress> tSocketAddrTbl;
    struct CNetInterface
    {
        std::string mAddress;
        bool isPublic;
        bool isServerName;
    };
    typedef std::list<CNetInterface> tInterfaceTbl;

    tRegistryTbl mRegistryTbl;
    CFdbMessageHandle<CNameServer> mMsgHdl;
    CFdbSubscribeHandle<CNameServer> mSubscribeHdl;

#if defined(__WIN32__) || defined(CONFIG_FORCE_LOCALHOST)
    CTCPAddressAllocator mLocalAllocator; // local host address(lo) allocator
#else
    CIPCAddressAllocator mIPCAllocator; // UDS address allocator
#endif
    tTCPAllocatorTbl mTCPAllocators; // TCP (other than lo for windows) address allocator
    tUDPAllocatorTbl mUDPAllocators; // UDP port allocator
    CIntraHostProxy *mHostProxy;
    CServerSecurityConfig mServerSecruity;
    tInterfaceTbl mNetInterfaces;

    void populateAddrList(const tAddressDescTbl &addr_tbl, NFdbBase::FdbMsgAddressList &list,
                          EFdbSocketType type, bool allow_external_address = false);

    void onAllocServiceAddressReq(CBaseJob::Ptr &msg_ref);
    void onRegisterServiceReq(CBaseJob::Ptr &msg_ref);
    void onUnegisterServiceReq(CBaseJob::Ptr &msg_ref);
    void onQueryServiceReq(CBaseJob::Ptr &msg_ref);
    void onQueryServiceInterMachineReq(CBaseJob::Ptr &msg_ref);
    void onQueryPublicServiceReq(CBaseJob::Ptr &msg_ref);
    void onQueryHostReq(CBaseJob::Ptr &msg_ref);
    
    void onServiceOnlineReg(CBaseJob::Ptr &msg_ref, const CFdbMsgSubscribeItem *sub_item);
    void onHostOnlineReg(CBaseJob::Ptr &msg_ref, const CFdbMsgSubscribeItem *sub_item);
    void onHostInfoReg(CBaseJob::Ptr &msg_ref, const CFdbMsgSubscribeItem *sub_item);
    void onWatchdogReg(CBaseJob::Ptr &msg_ref, const CFdbMsgSubscribeItem *sub_item);

    CFdbAddressDesc *findAddress(EFdbSocketType type, const char *url);
    void createTCPAllocator();
    bool allocateAddress(IAddressAllocator &allocator, FdbServerType svc_type,
                         CAllocatedAddress &allocated_addr, bool secure);
    
    IAddressAllocator *getTCPAllocator(const std::string &ip_address);
    void allocateTCPAddress(IAddressAllocator &allocator, FdbServerType svc_type, 
                            tSocketAddrTbl &sckt_addr_tbl, bool allow_normal, bool allow_secure);
    void allocateTCPAddress(const std::string &svc_name, tSocketAddrTbl &sckt_addr_tbl,
                            bool allow_normal, bool allow_secure);
    void allocateTCPAddress(FdbServerType svc_type, tSocketAddrTbl &sckt_addr_tbl,
                            bool allow_normal, bool allow_secure);
    void allocateIPCAddress(const std::string &svc_name, tSocketAddrTbl &sckt_addr_tbl);

    EFdbSocketType getSocketType(FdbSessionId_t sid);
    void removeService(tRegistryTbl::iterator &it);
    void connectToHostServer(const char *hs_url, bool is_local);
    bool addressRegistered(const tAddressDescTbl &addr_list, CFdbSocketAddr &sckt_addr);
    void addOneServiceAddress(const std::string &svc_name,
                              CSvcRegistryEntry &addr_tbl,
                              EFdbSocketType skt_type,
                              NFdbBase::FdbMsgAddressList *msg_addr_list);
    bool addServiceAddress(const std::string &svc_name,
                            CSvcRegistryEntry &addr_tbl,
                            EFdbSocketType skt_type,
                            NFdbBase::FdbMsgAddressList *msg_addr_list);
    bool addServiceAddress(const std::string &svc_name,
                            const char *endpoint_name,
                            FdbSessionId_t sid,
                            EFdbSocketType skt_type,
                            NFdbBase::FdbMsgAddressList *msg_addr_list,
                            uint32_t flag);
    void setHostInfo(CFdbSession *session, NFdbBase::FdbMsgServiceInfo *msg_svc_info, const char *svc_name);
    void broadServiceAddress(tRegistryTbl::iterator &reg_it, CFdbMessage *msg, FdbMsgCode_t msg_code);
    bool bindNsAddress(tAddressDescTbl &addr_tbl);
    bool rebindToAddress(CFdbAddressDesc *addr_desc, const char *svc_name, const char *endpoint_name);
    void populateTokensRemote(const CFdbToken::tTokenList &tokens,
                               NFdbBase::FdbMsgAddressList &addr_list,
                               CFdbSession *session);
    void broadcastSvcAddrRemote(const CFdbToken::tTokenList &tokens,
                                 NFdbBase::FdbMsgAddressList &addr_list,
                                 CFdbMessage *msg);
    void broadcastSvcAddrRemote(const CFdbToken::tTokenList &tokens,
                                 NFdbBase::FdbMsgAddressList &addr_list,
                                 CFdbSession *session);
    void broadcastSvcAddrRemote(const CFdbToken::tTokenList &tokens,
                                 NFdbBase::FdbMsgAddressList &addr_list);
    void populateTokensLocal(const CFdbToken::tTokenList &tokens,
                              NFdbBase::FdbMsgAddressList &addr_list,
                              CFdbSession *session);
    void broadcastSvcAddrLocal(const CFdbToken::tTokenList &tokens,
                                NFdbBase::FdbMsgAddressList &addr_list,
                                CFdbMessage *msg);
    void broadcastSvcAddrLocal(const CFdbToken::tTokenList &tokens,
                                NFdbBase::FdbMsgAddressList &addr_list,
                                CFdbSession *session);
    void broadcastSvcAddrLocal(const CFdbToken::tTokenList &tokens,
                                NFdbBase::FdbMsgAddressList &addr_list);

    int32_t getSecurityLevel(CFdbSession *session, const char *svc_name);

    void prepareAddress(const CFdbAddressDesc &addr_desc, NFdbBase::FdbMsgAddressItem *item);
    bool allocateUDPPort(const char *ip_address, int32_t &port);
    void allocateUDPPortForClients(NFdbBase::FdbMsgAddressList &addr_list);
    CFdbAddressDesc *findUDPPort(const char *ip_address, int32_t port);
    void setServiceInfo(NFdbBase::FdbMsgAddressList &addr_list, const char *svc_name,
                        const char *endpoint_name, bool is_local, CBASE_tProcId pid);
    void setServiceInfo(NFdbBase::FdbMsgAddressList &addr_list, const CSvcRegistryEntry &registry,
                        bool is_local, CBASE_tProcId pid);
    
    void importNetInterface(const char *net_interface, bool is_server_name);

    friend class CInterNameProxy;
    friend class CIntraHostProxy;
};

#endif
