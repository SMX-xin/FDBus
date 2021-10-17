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
#ifndef __CBASESESSION_H__
#define __CBASESESSION_H__

#include <string>
#include "common_defs.h"
#include "CBaseFdWatch.h"
#include "CFdbMessage.h"

namespace ipc {
namespace fdbus {
class CFdbSessionContainer;
class CSocketImp;
class CFdbMessage;

class CBaseSession : public CBaseFdWatch
{
public:
    struct CStatisticsData
    {
        uint32_t mSyncRequest;
        uint32_t mSyncReply;
        uint32_t mAsyncRequest;
        uint32_t mAsyncReply;
        uint32_t mBroadcast;
        uint32_t mPublish;
        uint32_t mSend;
        uint32_t mGetEvent;
        uint32_t mReturnEvent;
        uint32_t mSyncStatus;
        uint32_t mAsyncStatus;
        CStatisticsData()
            : mSyncRequest(0)
            , mSyncReply(0)
            , mAsyncRequest(0)
            , mAsyncReply(0)
            , mBroadcast(0)
            , mPublish(0)
            , mSend(0)
            , mGetEvent(0)
            , mReturnEvent(0)
            , mSyncStatus(0)
            , mAsyncStatus(0)
        {
        }
    };
    struct CStatistics
    {
        CStatisticsData mTx;
        CStatisticsData mRx;
    };
    CBaseSession(CFdbSessionContainer *container, CSocketImp *socket);
    CFdbSessionContainer *container()
    {
        return mContainer;
    }
    CSocketImp *getSocket()
    {
        return mSocket;
    }
    const CFdbMsgPrefix &msgPrefix() const
    {
        return mMsgPrefix;
    }
    uint8_t *payloadBuffer()
    {
        auto buffer = mPayloadBuffer;
        mPayloadBuffer = 0;
        return buffer;
    }
    virtual FdbSessionId_t sid() const
    {
        return FDB_INVALID_ID;
    }
    const std::string &senderName() const
    {
        return mSenderName;
    }
    void senderName(const char *name)
    {
        mSenderName = name;
    }

    virtual EFdbQOS qos() {return FDB_QOS_INVALID;}

    bool isSecure() const;

    const CStatistics &getStatistics() const
    {
        return mStatistics;
    }
protected:
    CFdbSessionContainer *mContainer;
    CSocketImp *mSocket;
    uint8_t *mPayloadBuffer;
    CFdbMsgPrefix mMsgPrefix;
    std::string mSenderName;
    CStatistics mStatistics;

    void onInput();
    void onInputReady();
    int32_t readStream(uint8_t *data, int32_t size);

    virtual bool sendMessage(CFdbMessage* msg) { return false; }

    virtual bool receiveData(uint8_t *buf, int32_t size) {return false;}
    virtual void doRequest(NFdbBase::CFdbMessageHeader &head) {}
    virtual void doResponse(NFdbBase::CFdbMessageHeader &head) {}
    virtual void doBroadcast(NFdbBase::CFdbMessageHeader &head) {}
    virtual void doSubscribeReq(NFdbBase::CFdbMessageHeader &head, bool subscribe) {}
    virtual void doUpdate(NFdbBase::CFdbMessageHeader &head) {}

    void doStatistics(EFdbMessageType type, uint32_t flag, CStatisticsData &stat_data);

private:
    void parsePrefix(const uint8_t *data);
    void processPayload();
};

}
}
#endif

