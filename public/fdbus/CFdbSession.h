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

#ifndef _CFDBSESSION_
#define _CFDBSESSION_

#include <string>
#include "CBaseSession.h"
#include "common_defs.h"
//#include "CFdbMessage.h"
#include "CBaseJob.h"
#include "CEntityContainer.h"
#include "CFdbSessionContainer.h"
#include "CFdbMessage.h"

namespace ipc {
namespace fdbus {
struct CFdbSessionInfo
{
    CFdbSocketInfo mContainerSocket;
    CFdbSocketCredentials const *mCred;
    CFdbSocketConnInfo const *mConn;
};

class CFdbMessage;

namespace NFdbBase {
    class CFdbMessageHeader;
}
class CFdbSession : public CBaseSession
{
public:
    CFdbSession(FdbSessionId_t sid, CFdbSessionContainer *container, CSocketImp *socket);
    virtual ~CFdbSession();

    bool sendMessage(const uint8_t *buffer, int32_t size);
    bool sendMessage(CBaseJob::Ptr &ref);
    bool sendMessage(CFdbMessage *msg);
    FdbSessionId_t sid() const
    {
        return mSid;
    }
    void sid(FdbSessionId_t sid)
    {
        mSid = sid;
    }
    void securityLevel(int32_t level);
    int32_t securityLevel() const
    {
        return mSecurityLevel;
    }
    void token(const char *token);
    const std::string &token()
    {
        return mToken;
    }
    CBASE_tProcId pid() const
    {
        return mPid;
    }
    void pid(CBASE_tProcId pid)
    {
        mPid = pid;
    }
    bool hostIp(std::string &host_ip);
    bool peerIp(std::string &host_ip);

    const std::string &getEndpointName() const;
    void terminateMessage(CBaseJob::Ptr &job, int32_t status, const char *reason);
    void terminateMessage(FdbMsgSn_t msg, int32_t status, const char *reason = 0);
    void getSessionInfo(CFdbSessionInfo &info);
    CFdbMessage *peepPendingMessage(FdbMsgSn_t sn);

    bool connected(const CFdbSocketAddr &addr);
    bool bound(const CFdbSocketAddr &addr);
    EFdbQOS qos();
    void scanLifeTime();
    const std::string &getUDPDestAddr(int32_t &port) const
    {
        port = mPeerUDPPort;
        return mPeerUDPIp;
    }
    void setUDPDestAddr(const char *ip_addr, int32_t port);
protected:
    void onError();
    void onHup();
    void doRequest(NFdbBase::CFdbMessageHeader &head);
    void doResponse(NFdbBase::CFdbMessageHeader &head);
    void doBroadcast(NFdbBase::CFdbMessageHeader &head);
    void doSubscribeReq(NFdbBase::CFdbMessageHeader &head, bool subscribe);
    void doUpdate(NFdbBase::CFdbMessageHeader &head);
    int32_t writeStream(const uint8_t *data, int32_t size);
    bool receiveData(uint8_t *buf, int32_t size);
private:
    typedef CEntityContainer<FdbMsgSn_t, CBaseJob::Ptr> PendingMsgTable_t;

    PendingMsgTable_t mPendingMsgTable;
    FdbSessionId_t mSid;
    int32_t mSecurityLevel;
    std::string mToken;
    int32_t mRecursiveDepth;
    CBASE_tProcId mPid;
    std::string mPeerUDPIp;
    tFdbIpV4 mPeerUDPIpDigit;
    int32_t mPeerUDPPort;

};

}
}
#endif
