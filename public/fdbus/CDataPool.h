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

#ifndef __CDATAPOOL_H__
#define __CDATAPOOL_H__

#include <list>
#include <map>
#include <functional>
#include <string>
#include <fdbus/CNotificationCenter.h>
#include <fdbus/CFdbIfNameServer.h>
#include <fdbus/CFdbMsgDispatcher.h>
#include <fdbus/dp_common.h>

namespace ipc {
namespace fdbus {

class CDpClient;
class CDpServer;
class CBaseWorker;
class CFdbBaseContext;
class CDataPool;

struct CTopicAvailableInfo
{
    std::string mTopic;
    FdbMsgCode_t mTopicId;
    CDataPool *mPool;
    bool mAvailable;
};

typedef std::function<void(CTopicAvailableInfo &)> tTopicAvailableFn;
typedef void *tTopicAvailableHandler;

class CDataPool
{
public:
    CDataPool(const char *name = 0, CBaseWorker *handle_worker = 0, CFdbBaseContext *context = 0);
    bool joinDomain(FdbDomainId_t domain_id = FDB_DEFAULT_DOMAIN,
                    bool data_creater = true, bool data_listener = true);

    bool createData(const char *topic,
                    IFdbMsgBuilder &data,
                    bool allow_event_route = false,
                    tDispatcherCallbackFn modify_listener = 0);
    bool createData(const char *topic,
                    const uint8_t *data = 0,
                    int32_t size = 0,
                    bool allow_event_route = false,
                    tDispatcherCallbackFn modify_listener = 0);
    bool destroyData(const char *topic);
    bool publishData(const char *topic, IFdbMsgBuilder &data,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool publishData(const char *topic, const void *data = 0, int32_t size = 0,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool subscribeData(const char *topic, tDispatcherCallbackFn publish_listener);
    bool modifyData(const char *topic, IFdbMsgBuilder &data,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool modifyData(const char *topic, const void *data = 0, int32_t size = 0,
                    EFdbQOS qos = FDB_QOS_DEFAULT);
    tTopicAvailableHandler registerTopicAvailableListener(const char *topic, tTopicAvailableFn listener);

    bool createData(FdbMsgCode_t topic_id,
                    IFdbMsgBuilder &data,
                    bool allow_event_route = false,
                    tDispatcherCallbackFn modify_listener = 0);
    bool createData(FdbMsgCode_t topic_id,
                    const uint8_t *data = 0,
                    int32_t size = 0,
                    bool allow_event_route = false,
                    tDispatcherCallbackFn modify_listener = 0);
    bool destroyData(FdbMsgCode_t topic_id);
    bool publishData(FdbMsgCode_t topic_id, IFdbMsgBuilder &data,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool publishData(FdbMsgCode_t topic_id, const void *data = 0, int32_t size = 0,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool subscribeData(FdbMsgCode_t topic_id, tDispatcherCallbackFn publish_listener);
    bool modifyData(FdbMsgCode_t topic_id, IFdbMsgBuilder &data,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool modifyData(FdbMsgCode_t topic_id, const void *data = 0, int32_t size = 0,
                    EFdbQOS qos = FDB_QOS_DEFAULT);
    tTopicAvailableHandler registerTopicAvailableListener(FdbMsgCode_t topic_id, tTopicAvailableFn listener);

    bool createData(const char *topic,
                    FdbMsgCode_t topic_id,
                    IFdbMsgBuilder &data,
                    bool allow_event_route = false,
                    tDispatcherCallbackFn modify_listener = 0);
    bool createData(const char *topic,
                    FdbMsgCode_t topic_id,
                    const uint8_t *data = 0,
                    int32_t size = 0,
                    bool allow_event_route = false,
                    tDispatcherCallbackFn modify_listener = 0);
    bool destroyData(FdbMsgCode_t topic_id, const char *topic);
    bool publishData(FdbMsgCode_t topic_id, const char *topic, IFdbMsgBuilder &data,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool publishData(FdbMsgCode_t topic_id, const char *topic, const void *data = 0, int32_t size = 0,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool subscribeData(FdbMsgCode_t topic_id, const char *topic, tDispatcherCallbackFn publish_listener);
    bool modifyData(FdbMsgCode_t topic_id, const char *topic, IFdbMsgBuilder &data,
                     bool force_update = false, EFdbQOS qos = FDB_QOS_DEFAULT);
    bool modifyData(FdbMsgCode_t topic_id, const char *topic, const void *data = 0, int32_t size = 0,
                    EFdbQOS qos = FDB_QOS_DEFAULT);
    tTopicAvailableHandler registerTopicAvailableListener(const char *topic, FdbMsgCode_t topic_id,
                                                          tTopicAvailableFn listener);

    CBaseWorker *getHandleWorker() const
    {
        return mHandleWorker;
    }
    CFdbBaseContext *getContext() const
    {
        return mContext;
    }

    const std::string &name() const
    {
        return mName;
    }

    void name(const char *n)
    {
        if (n)
        {
            mName = n;
        }
    }

    void getTopicList(FdbMsgTopics *owned_topics, FdbMsgTopics *available_topics);

    FdbDomainId_t domainId() const
    {
        return mDomainId;
    }

private:
    typedef void (CDataPool::*tRemoteCallback)(CBaseJob::Ptr &msg_ref);
    typedef std::list<CDpClient *> tDpClientTbl;
    typedef std::map<std::string, std::map<FdbInstanceId_t, tDispatcherCallbackFn> > tPendingHandleTbl;

    std::string mName;
    FdbDomainId_t mDomainId;
    tDpClientTbl mDpClientTbl;
    CDpServer *mDpServer;
    tPendingHandleTbl mPendingHandle;
    CBaseWorker *mHandleWorker;
    CFdbBaseContext *mContext;
    CBaseNotificationCenter<CTopicAvailableInfo> mTopicAvailableNtfCenter;

    void connect(FdbMsgAddressList &msg_addr_list);
    CDpClient *findClient(const char *host_name, const char *svc_name, FdbInstanceId_t instance_id);
    void unregister(CDpClient *client);
    void callCreateData(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref);
    void callDestroyData(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref);
    void callSubscribeData(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref);
    void callGetTopicList(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref);

    void onTopicCreated(FdbMsgCode_t topic_id, const char *topic, CDpClient *client);
    void onTopicDestroyed(FdbMsgCode_t topic_id, const char *topic, CDpClient *client);

    bool doPublishData(CFdbMessage *msg);
    bool doModifyData(CFdbMessage *msg);
    void doGetTopicList(FdbMsgTopics *owned_topics, FdbMsgTopics *available_topics);

    friend class CServiceMonitor;
    friend class CDpClient;
    friend class CDpServer;
    friend class createDataJob;
    friend class destroyDataJob;
    friend class subscribeDataJob;
    friend class getTopicListJob;
};

}
}
#endif
