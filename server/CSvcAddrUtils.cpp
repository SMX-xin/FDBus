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

#include "CSvcAddrUtils.h"
#include "CFdbIfNameServer.h"
#include <utils/Log.h>

void CSvcAddrUtils::populateFromHostInfo(CFdbSvcAddress &exported_addr,
                                       NFdbBase::FdbMsgAddressList &export_addr_list, bool remove)
{
    export_addr_list.set_service_name(exported_addr.mSvcName);
    export_addr_list.set_endpoint_name(exported_addr.mEndpointName);
    export_addr_list.set_host_name(exported_addr.mHostName);
    export_addr_list.set_pid(0);
    export_addr_list.set_is_local(false);
    export_addr_list.populateTokens(exported_addr.mTokens);

    if (!remove)
    {
        auto export_addr_item = export_addr_list.add_address_list();
        export_addr_item->fromSocketAddress(exported_addr.mAddress);
        export_addr_item->set_udp_port(exported_addr.mUDPPort);
    }
}

void CSvcAddrUtils::populateFromHostInfo(tSvcAddrDescTbl &svc_addr_tbl,
                                      NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl)
{
    for (auto svc_it = svc_addr_tbl.begin(); svc_it != svc_addr_tbl.end(); ++svc_it)
    {
        populateFromHostInfo(svc_it->second, *svc_address_tbl.add_svc_address_list());
    }
}

void CSvcAddrUtils::populateToHostInfo(NFdbBase::FdbMsgExportSvcAddress &svc_address_tbl,
                                     tSvcAddrDescTbl &svc_addr_tbl)
{
    auto &addr_tbl = svc_address_tbl.svc_address_list();
    for (auto svc_it = addr_tbl.vpool().begin(); svc_it != addr_tbl.vpool().end(); ++svc_it)
    {
        auto &addr_list = *svc_it;
        auto &exported_addr = svc_addr_tbl[addr_list.service_name()];
        populateToHostInfo(addr_list, exported_addr);
    }
}

void CSvcAddrUtils::populateToHostInfo(NFdbBase::FdbMsgAddressList &addr_list, CFdbSvcAddress &exported_addr)
{
    for (auto addr_it = addr_list.address_list().vpool().begin();
         addr_it != addr_list.address_list().vpool().end(); ++addr_it)
    {
        auto &addr_item = *addr_it;
        addr_item.toSocketAddress(exported_addr.mAddress);
        exported_addr.mSvcName = addr_list.service_name();
        exported_addr.mEndpointName = addr_list.endpoint_name();
        exported_addr.mHostName = addr_list.host_name();
        exported_addr.mUDPPort = addr_item.udp_port();
        addr_list.dumpTokens(exported_addr.mTokens);
        break; // Only one address is needed; skip others
    }
}

void CSvcAddrUtils::compareSvcTable(NFdbBase::FdbMsgExportSvcAddress &new_address_tbl,
                                    tSvcAddrDescTbl &current_svc_tbl,
                                    tSvcAddrDescTbl &added_svc_tbl,
                                    tSvcAddrDescTbl &removed_svc_tbl)
{
    // if address of the service is in new_address_tbl but not in current svc list,
    // it is regarded as new
    auto &addr_tbl = new_address_tbl.svc_address_list();
    for (auto addr_it = addr_tbl.vpool().begin(); addr_it != addr_tbl.vpool().end(); ++addr_it)
    {
        auto &addr_list = *addr_it;
        auto svc_it = current_svc_tbl.find(addr_list.service_name());
        if (svc_it == current_svc_tbl.end())
        {
            auto &exported_addr = added_svc_tbl[addr_list.service_name()];
            populateToHostInfo(addr_list, exported_addr);
        }
    }

    // if a service is in current svc list but its address is not in new_address_tbl,
    // it is regarded as removed
    for (auto svc_it = current_svc_tbl.begin(); svc_it != current_svc_tbl.end(); ++svc_it)
    {
        auto &exported_addr = svc_it->second;
        bool found = false;
        for (auto addr_it = addr_tbl.vpool().begin(); addr_it != addr_tbl.vpool().end(); ++addr_it)
        {
            auto &addr_list = *addr_it;
            if (!exported_addr.mSvcName.compare(addr_list.service_name()))
            {
                found = true;
                break;
            }
        }
        if (!found)
        {
            auto &removed_addr = removed_svc_tbl[exported_addr.mSvcName];
            removed_addr = exported_addr;
        }
    }
}

void CSvcAddrUtils::printExternalSvc(const CFdbSvcAddress &svc, const char *prefix)
{
    LOG_I("%ssvc: %s, endpoint: %s, host: %s, url: %s, udp_port: %d, token: %s\n", prefix,
          svc.mSvcName.c_str(), svc.mEndpointName.c_str(), svc.mHostName.c_str(), svc.mAddress.mUrl.c_str(), svc.mUDPPort);
    for (auto it = svc.mTokens.begin(); it != svc.mTokens.end(); ++it)
    {
        LOG_I("%s    %s\n", prefix, it->c_str());
    }
}

void CSvcAddrUtils::printExternalSvcTbl(const tSvcAddrDescTbl &svc_tbl, const char *prefix)
{
    for (auto it = svc_tbl.begin(); it != svc_tbl.end(); ++it)
    {
        printExternalSvc(it->second, prefix);
    }
}

void CSvcAddrUtils::clearDuplicateService(tSvcAddrDescTbl &original, const tSvcAddrDescTbl &duplicate)
{
    for (auto orig_it = original.begin(); orig_it != original.end();)
    {
        auto &orig_svc = orig_it->second;
        auto the_it = orig_it;
        ++orig_it;
        for (auto dup_it = duplicate.begin(); dup_it != duplicate.end(); ++dup_it)
        {
            auto dup_svc = dup_it->second;
            if ((orig_svc.mSvcName == dup_svc.mSvcName) &&
                (orig_svc.mAddress.mUrl == dup_svc.mAddress.mUrl))
            {
                original.erase(the_it);
                break;
            }
        }
    }
}
