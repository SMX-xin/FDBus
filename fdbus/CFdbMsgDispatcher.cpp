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

#include <algorithm>
#include <utils/Log.h>
#include <fdbus/CFdbMsgDispatcher.h>

namespace ipc {
namespace fdbus {
bool CFdbMsgDispatcher::registerCallback(const CMsgHandleTbl &msg_tbl)
{
    bool ret = true;
    for (auto it = msg_tbl.mTable.begin(); it != msg_tbl.mTable.end(); ++it)
    {
        auto code = it->mCode;
        if (mRegistryTbl.find(code) != mRegistryTbl.end())
        {
            LOG_E("CFdbMsgDispatcher: handle for method %d is aready registered.\n", code);
            ret = false;
            continue;
        }
        mRegistryTbl[code] = *it;
    }
    return ret;
}

bool CFdbMsgDispatcher::processMessage(CBaseJob::Ptr &msg_ref, CFdbBaseObject *obj)
{
    CFdbMessage *msg = castToMessage<CFdbMessage *>(msg_ref);
    tRegistryTbl::iterator it = mRegistryTbl.find(msg->code());
    if ((it == mRegistryTbl.end()) || !it->second.mCallback)
    {
        return false;
    }
    auto worker = it->second.mWorker;
    if (!worker || worker->isSelf())
    {
        try // catch exception to avoid missing post processing
        {
            it->second.mCallback(msg_ref, obj);
        }
        catch (...)
        {
            LOG_E("CFdbMsgDispatcher: except is caught at processMessage!\n");
        }
    }
    else
    {
        CFdbMessage::tCallableFn inner = std::bind(it->second.mCallback, std::placeholders::_1, obj);
        CFdbMessage::tCallableFn outer = std::bind(&CFdbMessage::callbackWithAutoReply, msg,
                                                   std::placeholders::_1, inner);
        msg->setCallable(outer);
        worker->sendAsync(msg_ref);
    }
    return true;
}

bool CFdbMsgDispatcher::CMsgHandleTbl::add(FdbMsgCode_t code, tDispatcherCallbackFn callback,
                                CBaseWorker *worker)
{
    if (!callback)
    {
        return false;
    }
    mTable.resize(mTable.size() + 1);
    auto &item = mTable.back();
    item.mCode = code;
    item.mCallback = callback;
    item.mWorker = worker;
    return true;
}

CFdbSetEvtDispatcher::CSetEvtHandleItem *CFdbSetEvtDispatcher::findHandle(
                    FdbMsgCode_t msg_code, const char *topic)
{
    auto code_it = mRegistryTbl.find(msg_code);
    if (code_it != mRegistryTbl.end())
    {
        auto topic_it = code_it->second.find(topic);
        if (topic_it != code_it->second.end())
        {
            return &topic_it->second;
        }
    }
    return 0;
}

bool CFdbSetEvtDispatcher::registerCallback(const CSetEvtHandleTbl &handle_tbl)
{
    bool ret = true;
    for (auto it = handle_tbl.mTable.begin(); it != handle_tbl.mTable.end(); ++it)
    {
        if (findHandle(it->mCode, it->mTopic.c_str()))
        {
            LOG_E("CFdbMsgDispatcher: set handle for event %d topic %s is aready registered.\n",
                    it->mCode, it->mTopic.c_str());
            ret = false;
            continue;
        }
        mRegistryTbl[it->mCode][it->mTopic.c_str()] = *it;
    }
    return ret;
}

bool CFdbSetEvtDispatcher::processMessage(CBaseJob::Ptr &msg_ref, CFdbBaseObject *obj)
{
    CFdbMessage *msg = castToMessage<CFdbMessage *>(msg_ref);
    auto item = findHandle(msg->code(), msg->topic().c_str());
    if (!item || !item->mCallback)
    {
        return false;
    }
    auto worker = item->mWorker;
    if (!worker || worker->isSelf())
    {
        try // catch exception to avoid missing post processing
        {
            item->mCallback(msg_ref, obj);
        }
        catch (...)
        {
            LOG_E("CFdbMsgDispatcher: except is caught at processMessage!\n");
        }
    }
    else
    {
        CFdbMessage::tCallableFn inner = std::bind(item->mCallback, std::placeholders::_1, obj);
        CFdbMessage::tCallableFn outer = std::bind(&CFdbMessage::callbackWithAutoReply, msg,
                                                   std::placeholders::_1, inner);
        msg->setCallable(outer);
        worker->sendAsync(msg_ref);
    }
    return true;
}

bool CFdbSetEvtDispatcher::CSetEvtHandleTbl::add(FdbMsgCode_t code, tDispatcherCallbackFn callback,
                 CBaseWorker *worker, const char *topic)
{
    if (!callback)
    {
        return false;
    }
    mTable.resize(mTable.size() + 1);
    auto &item = mTable.back();
    item.mCode = code;
    item.mCallback = callback;
    if (topic)
    {
        item.mTopic = topic;
    }
    item.mWorker = worker;
    return true;
}

void CFdbEventDispatcher::registerCallback(const CEvtHandleTbl &evt_tbl,
                                           tRegistryHandleTbl *registered_evt_tbl)
{
    for (auto it = evt_tbl.mTable.begin(); it != evt_tbl.mTable.end(); ++it)
    {
        auto code = it->mCode;
        auto &topic = it->mTopic;
        CFdbEventDispatcher::tRegEntryId id = mRegIdAllocator++;
        mRegistryTbl[code][topic][id] = *it;
        if (registered_evt_tbl)
        {
            registered_evt_tbl->push_back(id);
        }
    }
}

bool CFdbEventDispatcher::processMessage(CBaseJob::Ptr &msg_ref,
                                         FdbMsgCode_t code,
                                         CFdbBaseObject *obj,
                                         const tRegistryHandleTbl *registered_evt_tbl)
{
    CFdbMessage *msg = castToMessage<CFdbMessage *>(msg_ref);
    auto it_topics = mRegistryTbl.find(code);
    if (it_topics != mRegistryTbl.end())
    {
        auto &topics = it_topics->second;
        bool all_topics = msg->topic().empty();
        auto it_callbacks = all_topics ? topics.begin() : topics.find(msg->topic());
        for (; it_callbacks != topics.end(); ++it_callbacks)
        {
            tEvtHandlePtrTbl handles_to_invoke;
            auto &callbacks = it_callbacks->second;
            if (registered_evt_tbl && !registered_evt_tbl->empty())
            {
                for (auto it_callback = callbacks.begin(); it_callback != callbacks.end(); ++it_callback)
                {
                    auto reg_id = it_callback->first;
                    auto it_reg_id = std::find(registered_evt_tbl->begin(), registered_evt_tbl->end(), reg_id);
                    if (it_reg_id != registered_evt_tbl->end())
                    {
                        handles_to_invoke.push_back(&(it_callback->second));
                    }
                }
            }
            else
            {
                for (auto it_callback = callbacks.begin(); it_callback != callbacks.end(); ++it_callback)
                {
                    handles_to_invoke.push_back(&(it_callback->second));
                }
            }
            if (handles_to_invoke.size() < 1)
            {
                return true;
            }

            auto handle = handles_to_invoke.front();
            if (handles_to_invoke.size() == 1)
            {
                fdbMigrateCallback(msg_ref, msg, handle->mCallback, handle->mWorker, obj);
                return true;
            }
            
            auto next_msg = new CFdbMessage(msg);
            CFdbMessage *cur_msg;
            fdbMigrateCallback(msg_ref, msg, handle->mCallback, handle->mWorker, obj);
            for (auto it_callback = handles_to_invoke.begin() + 1; it_callback != handles_to_invoke.end();)
            {
                cur_msg = next_msg;
                auto cur_it = it_callback++;
                if (it_callback != handles_to_invoke.end())
                {
                    next_msg = new CFdbMessage(msg);
                }
                CBaseJob::Ptr cur_msg_ref(cur_msg);
                fdbMigrateCallback(cur_msg_ref, cur_msg, (*cur_it)->mCallback, (*cur_it)->mWorker, obj);
            }
            if (!all_topics)
            {
                break;
            }
        }
    }
    return true;
}

void CFdbEventDispatcher::dumpEvents(tEvtHandleTbl &event_table)
{
    for (auto it_topics = mRegistryTbl.begin(); it_topics != mRegistryTbl.end(); ++it_topics)
    {
        FdbMsgCode_t code = it_topics->first;
        auto &topics = it_topics->second;
        for (auto it_callbacks = topics.begin(); it_callbacks != topics.end(); ++it_callbacks)
        {
            const char *topic = it_callbacks->first.c_str();
            event_table.resize(event_table.size() + 1);
            auto &item = event_table.back();
            item.mCode = code;
            item.mTopic = topic;
        }
    }
}

bool CFdbEventDispatcher::CEvtHandleTbl::add(FdbMsgCode_t code,
                                             tDispatcherCallbackFn callback,
                                             CBaseWorker *worker, const char *topic)
{
    if (!callback)
    {
        return false;
    }
    mTable.resize(mTable.size() + 1);
    auto &item = mTable.back();
    item.mCode = code;
    item.mCallback = callback;
    if (topic)
    {
        item.mTopic = topic;
    }
    item.mWorker = worker;
    return true;
}

bool CFdbEventDispatcher::CEvtHandleTbl::addGroup(FdbMsgCode_t group,
                                            tDispatcherCallbackFn callback,
                                            CBaseWorker *worker, const char *topic)
{
    return add(fdbMakeGroupEvent(group), callback, worker, topic);
}

void fdbMigrateCallback(CBaseJob::Ptr &msg_ref, CFdbMessage *msg, tDispatcherCallbackFn &fn,
                               CBaseWorker *worker, CFdbBaseObject *obj)
{
    if (!fn)
    {
        return;
    }
    if (!worker || worker->isSelf())
    {
        if (fn)
        {
            try // catch exception to avoid missing post processing
            {
                fn(msg_ref, obj);
            }
            catch (...)
            {
                LOG_E("fdbMigrateCallback: except is caught!\n");
            }
        }
    }
    else
    {
        msg->setCallable(std::bind(fn, std::placeholders::_1, obj));
        worker->sendAsync(msg_ref);
    }
                               }
                               }
}
