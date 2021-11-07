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

#ifndef _CBASENAMEPROXY_H_
#define _CBASENAMEPROXY_H_

#include <fdbus/common_defs.h>
#include <fdbus/CBaseClient.h>
#include <server/CFdbIfNameServer.h>
#include <fdbus/CBaseJob.h>
#include <fdbus/CMethodLoopTimer.h>

namespace ipc {
namespace fdbus {
class CFdbSession;

class CBaseNameProxy : public CBaseClient
{
public:
    CBaseNameProxy();

    virtual void addServiceListener(const char *svc_name) {}
    virtual void addServiceListener(const char *svc_name, CBaseJob::Ptr &msg_ref) {}
    virtual void removeServiceListener(const char *svc_name) {}
    void enableNsMonitor(bool enb)
    {
        mEnableReconnectToNS = enb;
    }

    const std::string &getNsUrl() const
    {
        return mNsUrl;
    }

    bool connectToNameServer();

protected:
    bool mEnableReconnectToNS;
    class CConnectTimer : public CMethodLoopTimer<CBaseNameProxy>
    {
    public:
        CConnectTimer(CBaseNameProxy *proxy);
        void fire();
    };
    CConnectTimer mConnectTimer;

    void subscribeListener(FdbNsMsgCode code, const char *svc_name);
    void unsubscribeListener(FdbNsMsgCode code, const char *svc_name);
    virtual void validateUrl(FdbMsgAddressList &msg_addr_list, CFdbSession *session) {}

    void onConnectTimer(CMethodLoopTimer<CBaseNameProxy> *timer);

    void onOnline(const CFdbOnlineInfo &info);
    void onOffline(const CFdbOnlineInfo &info);

    std::string mNsUrl;
};
}
}
#endif
