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

#include <fdbus/CDataPool.h>
#include <fdbus/CBaseSocketFactory.h>
#include <fdbus/CFdbContext.h>
#include <fdbus/CIntraNameProxy.h>
#include <utils/Log.h>
#include <string.h>

#include "CDpClient.h"
#include "CDpServer.h"

#define FDB_DP_DEFAULT_TOPIC_ID     (FDB_EVENT_ID_MASK - 1)
#define FDB_DP_DEFAULT_TOPIC_STR    "----"

namespace ipc {
namespace fdbus {

class CServiceMonitor : public CBaseNotification<FdbMsgAddressList>
{
public:
    CServiceMonitor(CBaseWorker *worker, CDataPool *pool)
        : CBaseNotification<FdbMsgAddressList>(worker)
        , mPool(pool)
    {}
protected:
    void run(FdbMsgAddressList &msg_addr_list)
    {
        mPool->connect(msg_addr_list);
    }
private:
    CDataPool *mPool;
};

CDataPool::CDataPool(const char *name, CBaseWorker *handle_worker, CFdbBaseContext *context)
    : mName(name ? name : "DefaultPool")
    , mDomainId(FDB_DEFAULT_DOMAIN)
    , mDpServer(0)
    , mHandleWorker(handle_worker)
    , mContext(context)
{
    if (!mContext)
    {
        mContext = FDB_CONTEXT;
    }
}

void CDataPool::connect(FdbMsgAddressList &msg_addr_list)
{
    const char *host_name = msg_addr_list.host_name().c_str();
    const char *svc_name = msg_addr_list.service_name().c_str();
    FdbInstanceId_t instance_id = msg_addr_list.instance_id();
    bool is_local = msg_addr_list.is_local();
    bool disconnect = msg_addr_list.address_list().empty();

    if (fdbEventGroup(instance_id) != mDomainId)
    {
        return;
    }

    if (is_local && mDpServer && (mDpServer->instanceId() == instance_id))
     {  // do not connect to self. instance id is unique inside a host; however, for different
        // host, instance id might be the same. In this case, we shall still connect to it. If
        // 'is_local' is true, the service is located at the same host; thereby we shall not
        // connect with it because it is the service belong to the same data pool.
        return;
    }

    auto dp_client = findClient(host_name, svc_name, instance_id);
    if (disconnect)
    {
        if (dp_client)
        {
            dp_client->doDisconnect();
        }
    }
    else if (!dp_client)
    {
        auto dp_client = new CDpClient(this, host_name, mName.c_str(), mHandleWorker, mContext);
        mDpClientTbl.push_back(dp_client);

        // TODO: get UDP from name server!!!
        // This is just a workaround since we are not able to get UDP from NS monitor.
        auto &addr_list = msg_addr_list.address_list();
        for (auto it = addr_list.vpool().begin(); it != addr_list.vpool().end(); ++it)
        {
            if (it->has_udp_port())
            {
                it->set_udp_port(FDB_INET_PORT_AUTO);
            }
        }
        bool udp_failure = false;
        bool udp_success = false;
        bool tcp_failure = false;
        CIntraNameProxy::doConnectToAddress(dp_client, msg_addr_list, udp_failure, udp_success, tcp_failure);
    }
}

CDpClient *CDataPool::findClient(const char *host_name, const char *svc_name, FdbInstanceId_t instance_id)
{
    for (auto it = mDpClientTbl.begin(); it != mDpClientTbl.end(); ++it)
    {
        auto client = *it;
        if ((client->instanceId() == instance_id) &&
            (client->nsName() == svc_name) &&
            (client->hostName() == host_name))
        {
            return client;
        }
    }
    return 0;
}

void CDataPool::unregister(CDpClient *client)
{
    for (auto it = mDpClientTbl.begin(); it != mDpClientTbl.end(); ++it)
    {
        if (*it == client)
        {
            mDpClientTbl.erase(it);
            break;
        }
    }
}

bool CDataPool::joinDomain(FdbDomainId_t domain_id, bool data_creater, bool data_listener)
{
    mDomainId = domain_id;
    if (data_creater)
    {
        mDpServer = new CDpServer(this, mName.c_str(), mHandleWorker, mContext);
        std::string url;
        CBaseSocketFactory::buildUrl(url, FDB_DATAPOOL_SERVER_NAME, fdbMakeGroupEvent(domain_id));
        mDpServer->bind(url.c_str());
    }

    if (data_listener)
    {
        auto ns_proxy = FDB_CONTEXT->getNameProxy();
        if (ns_proxy)
        {
            ns_proxy->monitorService(new CServiceMonitor(mContext, this),
                                     FDB_DATAPOOL_SERVER_NAME,
                                     fdbMakeGroupEvent(domain_id));
        }
    }

    return true;
}

class createDataJob : public CMethodJob<CDataPool>
{
public:
    createDataJob(CDataPool *pool,
                  FdbMsgCode_t topic_id,
                  const char *topic,
                  uint8_t *buffer,
                  int32_t size,
                  bool allow_event_route,
                  tDispatcherCallbackFn modify_listener)
        : CMethodJob<CDataPool>(pool, &CDataPool::callCreateData, JOB_FORCE_RUN)
        , mTopicId(topic_id)
        , mTopic(topic)
        , mBuffer(buffer)
        , mSize(size)
        , mAllowRoute(allow_event_route)
        , mModifyListener(modify_listener)
    {
    }
    FdbMsgCode_t mTopicId;
    std::string mTopic;
    uint8_t *mBuffer;
    int32_t mSize;
    bool mAllowRoute;
    tDispatcherCallbackFn mModifyListener;
};

void CDataPool::callCreateData(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref)
{
    if (!mDpServer)
    {
        return;
    }
    auto the_job = fdb_dynamic_cast_if_available<createDataJob *>(job);
    mDpServer->createData(the_job->mTopicId,
                          the_job->mTopic.c_str(),
                          the_job->mBuffer,
                          the_job->mSize,
                          the_job->mAllowRoute,
                          the_job->mModifyListener);
}

bool CDataPool::createData(const char *topic,
                           FdbMsgCode_t topic_id,
                           IFdbMsgBuilder &data,
                           bool allow_event_route,
                           tDispatcherCallbackFn modify_listener)
{
    int32_t size = data.build();
    if (size < 0)
    {
        return false;
    }
    uint8_t *raw_data = 0;
    try
    {
        raw_data = new uint8_t[size];
    }
    catch (...)
    {
        LOG_E("CDataPool: fail to allocate event cache with size %d\n", size);
    }
    if (raw_data)
    {
        data.toBuffer(raw_data, size);
    }
    else
    {
        return false;
    }

    if (!topic)
    {
        topic = "";
    }

    return mContext->sendAsyncEndeavor(new createDataJob(this, topic_id, topic, raw_data, size, allow_event_route, modify_listener));
}

bool CDataPool::createData(const char *topic,
                           FdbMsgCode_t topic_id,
                           const uint8_t *data,
                           int32_t size,
                           bool allow_event_route,
                           tDispatcherCallbackFn modify_listener)
{
    uint8_t *raw_data = 0;
    if (data && size)
    {
        try
        {
            raw_data = new uint8_t[size];
        }
        catch (...)
        {
            LOG_E("CDataPool: fail to allocate event cache with size %d\n", size);
        }
    }
    if (raw_data)
    {
        memcpy(raw_data, data, size);
    }

    if (!topic)
    {
        topic = "";
    }
    return mContext->sendAsyncEndeavor(new createDataJob(this, topic_id, topic, raw_data, size, allow_event_route, modify_listener));
}

class destroyDataJob : public CMethodJob<CDataPool>
{
public:
    destroyDataJob(CDataPool *pool,
                  FdbMsgCode_t topic_id,
                  const char *topic)
        : CMethodJob<CDataPool>(pool, &CDataPool::callDestroyData, JOB_FORCE_RUN)
        , mTopicId(topic_id)
        , mTopic(topic)
    {
    }
    FdbMsgCode_t mTopicId;
    std::string mTopic;
};

void CDataPool::callDestroyData(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref)
{
    if (!mDpServer)
    {
        return;
    }
    auto the_job = fdb_dynamic_cast_if_available<destroyDataJob *>(job);
    mDpServer->destroyData(the_job->mTopicId, the_job->mTopic.c_str());
}

bool CDataPool::destroyData(FdbMsgCode_t topic_id, const char *topic)
{
    if (!topic)
    {
        topic = "";
    }

    return mContext->sendAsyncEndeavor(new destroyDataJob(this, topic_id, topic));
}

bool CDataPool::doPublishData(CFdbMessage *msg)
{
    msg->setCallable([this](CBaseJob::Ptr &msg_ref)
        {
            auto msg = castToMessage<CBaseMessage *>(msg_ref);
            if (!this->mDpServer || !this->mDpServer->publishData(msg))
            {
                for (auto it = this->mDpClientTbl.begin(); it != this->mDpClientTbl.end(); ++it)
                {
                    auto client = *it;
                    if (client->publishData(msg))
                    {
                        break;
                    }
                }
            }
        });
    return mContext->sendAsyncEndeavor(msg);
}

bool CDataPool::publishData(FdbMsgCode_t topic_id, const char *topic, IFdbMsgBuilder &data,
                            bool force_update, EFdbQOS qos)
{
    auto msg = new CBaseMessage(topic_id, qos);
    msg->topic(topic);
    if (!msg->serialize(data))
    {
        delete msg;
        return false;
    }
    msg->forceUpdate(force_update);
    return doPublishData(msg);
}

bool CDataPool::publishData(FdbMsgCode_t topic_id, const char *topic, const void *data, int32_t size,
                 bool force_update, EFdbQOS qos)
{
    auto msg = new CBaseMessage(topic_id, qos);
    msg->topic(topic);
    if (!msg->serialize(data, size))
    {
        delete msg;
        return false;
    }
    msg->forceUpdate(force_update);
    return doPublishData(msg);
}

bool CDataPool::doModifyData(CFdbMessage *msg)
{
    msg->setCallable([this](CBaseJob::Ptr &msg_ref)
        {
            auto msg = castToMessage<CBaseMessage *>(msg_ref);
            for (auto it = this->mDpClientTbl.begin(); it != this->mDpClientTbl.end(); ++it)
            {
                auto client = *it;
                if (client->modifyData(msg))
                {
                    break;
                }
            }
        });
    return mContext->sendAsyncEndeavor(msg);
}

bool CDataPool::modifyData(FdbMsgCode_t topic_id, const char *topic, IFdbMsgBuilder &data,
                            bool force_update, EFdbQOS qos)
{
    auto msg = new CBaseMessage(topic_id, qos);
    msg->topic(topic);
    if (!msg->serialize(data))
    {
        delete msg;
        return false;
    }
    msg->forceUpdate(force_update);
    return doModifyData(msg);
}

bool CDataPool::modifyData(FdbMsgCode_t topic_id, const char *topic,
                           const void *data, int32_t size,
                           EFdbQOS qos)
{
    auto msg = new CBaseMessage(topic_id, qos);
    msg->topic(topic);
    if (!msg->serialize(data, size))
    {
        delete msg;
        return false;
    }

    return doModifyData(msg);
}

class subscribeDataJob : public CMethodJob<CDataPool>
{
public:
    subscribeDataJob(CDataPool *pool,
                  FdbMsgCode_t topic_id,
                  const char *topic,
                  tDispatcherCallbackFn publish_listener)
        : CMethodJob<CDataPool>(pool, &CDataPool::callSubscribeData, JOB_FORCE_RUN)
        , mTopicId(topic_id)
        , mTopic(topic)
        , mPublishListener(publish_listener)
    {
    }
    FdbMsgCode_t mTopicId;
    std::string mTopic;
    tDispatcherCallbackFn mPublishListener;
};

void CDataPool::callSubscribeData(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref)
{
    auto the_job = fdb_dynamic_cast_if_available<subscribeDataJob *>(job);
    bool subscribed = false;
    for (auto it = this->mDpClientTbl.begin(); it != this->mDpClientTbl.end(); ++it)
    {
        auto client = *it;
        if (client->subscribeData(the_job->mTopicId, the_job->mTopic.c_str(), the_job->mPublishListener))
        {
            subscribed = true;
            break;
        }
    }
    
    if (!subscribed)
    {
        this->mPendingHandle[the_job->mTopic.c_str()][the_job->mTopicId] = the_job->mPublishListener;
    }
}

void CDataPool::onTopicCreated(FdbMsgCode_t topic_id, const char *topic, CDpClient *client)
{
    auto it_topic = mPendingHandle.find(topic);
    if (it_topic != mPendingHandle.end())
    {
        auto &listener_list = it_topic->second;
        auto it_listener = listener_list.find(topic_id);
        if (it_listener != listener_list.end())
        {
            client->subscribeData(topic_id, topic, it_listener->second);
            listener_list.erase(it_listener);
        }
        if (listener_list.empty())
        {
            mPendingHandle.erase(it_topic);
        }
    }

    CTopicAvailableInfo available_data = {topic, topic_id, this, true};
    mTopicAvailableNtfCenter.notify(available_data);
}

void CDataPool::onTopicDestroyed(FdbMsgCode_t topic_id, const char *topic, CDpClient *client)
{
    CTopicAvailableInfo available_data = {topic, topic_id, this, false};
    mTopicAvailableNtfCenter.notify(available_data);
}

bool CDataPool::subscribeData(FdbMsgCode_t topic_id, const char *topic, tDispatcherCallbackFn publish_listener)
{
    if (!topic)
    {
        topic = "";
    }

    return mContext->sendAsyncEndeavor(new subscribeDataJob(this, topic_id, topic, publish_listener));
}

void CDataPool::doGetTopicList(FdbMsgTopics *owned_topics, FdbMsgTopics *available_topics)
{
    if (mDpServer && owned_topics)
    {
        mDpServer->populateTopicList(*owned_topics);
    }

    if (available_topics)
    {
        for (auto it = this->mDpClientTbl.begin(); it != this->mDpClientTbl.end(); ++it)
        {
            auto client = *it;
            client->populateTopicList(*available_topics);
        }
    }
}

class getTopicListJob : public CMethodJob<CDataPool>
{
public:
    getTopicListJob(CDataPool *pool,
                    FdbMsgTopics *owned_topics,
                    FdbMsgTopics *available_topics)
        : CMethodJob<CDataPool>(pool, &CDataPool::callGetTopicList, JOB_FORCE_RUN)
        , mOwnedTopics(owned_topics)
        , mAvailableTopics(available_topics)
    {
    }
    FdbMsgTopics *mOwnedTopics;
    FdbMsgTopics *mAvailableTopics;
};

void CDataPool::callGetTopicList(CBaseWorker *worker, CMethodJob<CDataPool> *job, CBaseJob::Ptr &ref)
{
    auto the_job = fdb_dynamic_cast_if_available<getTopicListJob *>(job);
    doGetTopicList(the_job->mOwnedTopics, the_job->mAvailableTopics);
}

void CDataPool::getTopicList(FdbMsgTopics *owned_topics, FdbMsgTopics *available_topics)
{
    mContext->sendSyncEndeavor(new getTopicListJob(this, owned_topics, available_topics));
}

bool CDataPool::createData(const char *topic,
                           IFdbMsgBuilder &data,
                           bool allow_event_route,
                           tDispatcherCallbackFn modify_listener)
{
    return createData(topic, FDB_DP_DEFAULT_TOPIC_ID, data, allow_event_route, modify_listener);
}

bool CDataPool::createData(const char *topic,
                           const uint8_t *data,
                           int32_t size,
                           bool allow_event_route,
                           tDispatcherCallbackFn modify_listener)
{
    return createData(topic, FDB_DP_DEFAULT_TOPIC_ID, data, size, allow_event_route, modify_listener);
}

bool CDataPool::destroyData(const char *topic)
{
    return destroyData(FDB_DP_DEFAULT_TOPIC_ID, topic);
}

bool CDataPool::publishData(const char *topic, IFdbMsgBuilder &data,
                            bool force_update, EFdbQOS qos)
{
    return publishData(FDB_DP_DEFAULT_TOPIC_ID, topic, data, force_update, qos);
}

bool CDataPool::publishData(const char *topic, const void *data, int32_t size,
                            bool force_update, EFdbQOS qos)
{
    return publishData(FDB_DP_DEFAULT_TOPIC_ID, topic, data, size, force_update, qos);
}

bool CDataPool::subscribeData(const char *topic, tDispatcherCallbackFn publish_listener)
{
    return subscribeData(FDB_DP_DEFAULT_TOPIC_ID, topic, publish_listener);
}

bool CDataPool::modifyData(const char *topic, IFdbMsgBuilder &data,
                            bool force_update, EFdbQOS qos)
{
    return modifyData(FDB_DP_DEFAULT_TOPIC_ID, topic, data, force_update, qos);
}

bool CDataPool::modifyData(const char *topic, const void *data, int32_t size,
                            EFdbQOS qos)
{
    return modifyData(FDB_DP_DEFAULT_TOPIC_ID, topic, data, size, qos);
}

bool CDataPool::createData(FdbMsgCode_t topic_id,
                           IFdbMsgBuilder &data,
                           bool allow_event_route,
                           tDispatcherCallbackFn modify_listener)
{
    return createData(FDB_DP_DEFAULT_TOPIC_STR, topic_id, data, allow_event_route, modify_listener);
}

bool CDataPool::createData(FdbMsgCode_t topic_id,
                           const uint8_t *data,
                           int32_t size,
                           bool allow_event_route,
                           tDispatcherCallbackFn modify_listener)
{
    return createData(FDB_DP_DEFAULT_TOPIC_STR, topic_id, data, size, allow_event_route, modify_listener);
}

bool CDataPool::destroyData(FdbMsgCode_t topic_id)
{
    return destroyData(topic_id, FDB_DP_DEFAULT_TOPIC_STR);
}

bool CDataPool::publishData(FdbMsgCode_t topic_id, IFdbMsgBuilder &data,
                            bool force_update, EFdbQOS qos)
{
    return publishData(topic_id, FDB_DP_DEFAULT_TOPIC_STR, data, force_update, qos);
}

bool CDataPool::publishData(FdbMsgCode_t topic_id, const void *data, int32_t size,
                            bool force_update, EFdbQOS qos)
{
    return publishData(topic_id, FDB_DP_DEFAULT_TOPIC_STR, data, size, force_update, qos);
}

bool CDataPool::subscribeData(FdbMsgCode_t topic_id, tDispatcherCallbackFn publish_listener)
{
    return subscribeData(topic_id, FDB_DP_DEFAULT_TOPIC_STR, publish_listener);
}

bool CDataPool::modifyData(FdbMsgCode_t topic_id, IFdbMsgBuilder &data,
                            bool force_update, EFdbQOS qos)
{
    return modifyData(topic_id, FDB_DP_DEFAULT_TOPIC_STR, data, force_update, qos);
}

bool CDataPool::modifyData(FdbMsgCode_t topic_id, const void *data, int32_t size, EFdbQOS qos)
{
    return modifyData(topic_id, FDB_DP_DEFAULT_TOPIC_STR, data, size, qos);
}

class CTopicAvailableListener : public CBaseNotification<CTopicAvailableInfo>
{
public:
    CTopicAvailableListener(CBaseWorker *worker, tTopicAvailableFn listener_fn)
        : CBaseNotification<CTopicAvailableInfo>(worker)
        , mListenerFn(listener_fn)
        , mAlreadyAvailable(false)
    {}
protected:
    void run(CTopicAvailableInfo &data)
    {
        if (mListenerFn)
        {
            if (data.mAvailable ^ mAlreadyAvailable)
            {
                mAlreadyAvailable = !mAlreadyAvailable;
                mListenerFn(data);
            }
        }
    }
private:
    tTopicAvailableFn mListenerFn;
    bool mAlreadyAvailable;
};

tTopicAvailableHandler CDataPool::registerTopicAvailableListener(const char *topic,
                                                                 tTopicAvailableFn listener)
{
    return registerTopicAvailableListener(topic, FDB_DP_DEFAULT_TOPIC_ID, listener);
}

tTopicAvailableHandler CDataPool::registerTopicAvailableListener(FdbMsgCode_t topic_id,
                                                                 tTopicAvailableFn listener)
{
    return registerTopicAvailableListener(FDB_DP_DEFAULT_TOPIC_STR, topic_id, listener);
}

tTopicAvailableHandler CDataPool::registerTopicAvailableListener( const char *topic,
                                                                 FdbMsgCode_t topic_id,
                                                                 tTopicAvailableFn listener)
{
    auto notification = new CTopicAvailableListener(mHandleWorker, listener);
    mContext->sendAsyncEndeavor([this, topic_id, topic, notification]()
        {
            CBaseNotification<CTopicAvailableInfo>::Ptr ntf(notification);
            this->mTopicAvailableNtfCenter.subscribe(ntf);
            for (auto it = this->mDpClientTbl.begin(); it != this->mDpClientTbl.end(); ++it)
            {
                auto client = *it;
                if (client->topicCreated(topic, topic_id))
                {
                    CTopicAvailableInfo available_data = {topic, topic_id, this, true};
                    this->mTopicAvailableNtfCenter.notify(available_data, ntf);
                    break;
                }
            }
        }, false, JOB_FORCE_RUN);

    return (tTopicAvailableHandler)notification;
}

}
}

