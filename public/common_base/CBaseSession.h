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

class CFdbSessionContainer;
class CSocketImp;
class CFdbMessage;

class CBaseSession : public CBaseFdWatch
{
public:
    struct CStatisticsData
    {
        uint32_t mRequest;
        uint32_t mReply;
        uint32_t mBroadcast;
        uint32_t mPublish;
        CStatisticsData()
            : mRequest(0)
            , mReply(0)
            , mBroadcast(0)
            , mPublish(0)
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

    void doStatistics(FdbMsgCode_t code, CStatisticsData &stat_data);

private:
    void parsePrefix(const uint8_t *data);
    void processPayload();
};

#endif

