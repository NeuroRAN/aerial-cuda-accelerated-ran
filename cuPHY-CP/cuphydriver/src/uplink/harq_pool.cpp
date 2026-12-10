/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#define TAG (NVLOG_TAG_BASE_CUPHY_DRIVER + 18) // "DRV.HARQ_POOL"

#include "harq_pool.hpp"
#include "context.hpp"
#include "nvlog.hpp"
#include "exceptions.hpp"

#include <mutex>

//////////////////////////////////////////////////////////////////////////////////////////////////////////////
//// Pool of free HARQ buffers with fixed size
//////////////////////////////////////////////////////////////////////////////////////////////////////////////
HarqPool::HarqPool(size_t _size,size_t _sizePool, GpuDevice* _gDev, FronthaulHandle _fhi_handle)
    :
    size(_size), sizePool(_sizePool), gpuMemSize(0), gDev(_gDev)
{
    char * ring_name;

    if(size == 0)
        PHYDRIVER_THROW_EXCEPTIONS(EINVAL, "HarqPool bad input size");

    gDev->setDevice();

    ring_name = (char*) calloc(256, sizeof(char));
    snprintf(ring_name, 256, "HARQ_POOL_%zd", size);
    ring_info.count = sizePool;
    ring_info.socket_id = AERIAL_SOCKET_ID_ANY;
    ring_info.multi_producer = true;
    ring_info.multi_consumer = true;

    ring_info.name = (const char *)ring_name;
    // Create (DPDK) lockless ring to maintain the pool
    // Assume sizePool is a power of 2
    if(aerial_fh::ring_create(_fhi_handle, &ring_info, &hb_ring))
        PHYDRIVER_THROW_EXCEPTIONS(EINVAL, "aerial_fh::ring_create error");

    totRingElems = (int)aerial_fh::ring_free_count(hb_ring);

    // Create HARQ set of free buffers
    for(int i = 0; i < sizePool-1; i++)
    {
        dev_buf* _dev_buf = new dev_buf(size, gDev);
        gpuMemSize += _dev_buf->size_alloc;
        hb_list.push_back(std::unique_ptr<HarqBuffer>(new HarqBuffer(_dev_buf, size)));

        // Push all the HARQ buffers in the ring
        if(aerial_fh::ring_enqueue(hb_ring, (void*)hb_list[i].get()))
        {
            NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "Error inserting obj {}", i);
            PHYDRIVER_THROW_EXCEPTIONS(EINVAL, "aerial_fh::ring_enqueue error");
        }
        // else
          //   NVLOGI_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "Free item in the ring {}", (int)aerial_fh::ring_free_count(hb_ring));
    }

    NVLOGI_FMT_EVT(TAG, AERIAL_CUPHYDRV_API_EVENT, "HarqPool created with {} elements of size {}", countElements(), size);
}

HarqPool::~HarqPool() {
    for(auto& i:hb_list) {
        i.reset(nullptr);
    }

    hb_list.clear();
    if(aerial_fh::ring_destroy(hb_ring))
        NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "Error destroying hb_ring");
}

size_t HarqPool::getSize() const {
    return size;
}

size_t HarqPool::countElements() const {
    return sizePool - ((int)aerial_fh::ring_free_count(hb_ring));
}

size_t HarqPool::getGpuMemSize() const {
    return gpuMemSize;
}

// Allocate a buffer from FH rte_ring
HarqBuffer * HarqPool::pullBuffer() {

    HarqBuffer * buf = nullptr;

    if(aerial_fh::ring_dequeue(hb_ring, (void**)&buf))
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "aerial_fh::ring_dequeue");
        return nullptr;
    }

    if (buf == nullptr)
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "pullBuffer: nullptr");
        return nullptr;
    }

    buf->setInUse();

#ifdef DEBUG_HARQ_POOL
    if (buf->getSize() != size)
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "pullBuffer: Wrong HarqPool: size: {}-{} {}: rnti {} hpid{} cell_id {} TxCount={}",
                buf->getSize(), size, reinterpret_cast<void*>(buf), buf->getRnti(), buf->getHarqPid(), buf->getCellId(), buf->getTxCount());
    }

    if(buf->refAdd() != 0)
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "Dequeued used buf {}: rnti {} hpid{} cell_id {} TxCount={}",
                reinterpret_cast<void*>(buf), buf->getRnti(), buf->getHarqPid(), buf->getCellId(), buf->getTxCount());
    }
#endif

    return buf;
}

// Release the buffer back to FH rte_ring
int HarqPool::pushBuffer(HarqBuffer * buf) {

    if(!buf)
        return EINVAL;

    if (buf->getSize() != size)
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "Wrong HarqPool: size: {}-{} {}: rnti {} hpid{} cell_id {} TxCount={}",
                buf->getSize(), size, reinterpret_cast<void*>(buf), buf->getRnti(), buf->getHarqPid(), buf->getCellId(), buf->getTxCount());
    }

#ifdef DEBUG_HARQ_POOL
    int ref = buf->refSub();
    if (ref > 1)
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "Double enqueue buf {}: rnti {} hpid{} cell_id {} TxCount={}",
                reinterpret_cast<void*>(buf), buf->getRnti(), buf->getHarqPid(), buf->getCellId(), buf->getTxCount());
        return 0;
    }
    else if (ref < 1)
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "Double enqueue buf {}: SFN {}.{} rnti {} hpid{} cell_id {} TxCount={}",
                reinterpret_cast<void*>(buf), buf->getSfn(), buf->getSlot(), buf->getRnti(), buf->getHarqPid(), buf->getCellId(), buf->getTxCount());
        return 0;
    }
    NVLOGD_FMT(TAG, "clear buffer: {} SFN {}.{} rnti {} hPID {} ndi {} cell_id {}",
            reinterpret_cast<void*>(buf), buf->getSfn(), buf->getSlot(), buf->getRnti(), buf->getHarqPid(), buf->getCellId());
#endif

    buf->clear();

    if(aerial_fh::ring_enqueue(hb_ring, (void*)buf))
    {
        NVLOGE_FMT(TAG, AERIAL_ORAN_FH_EVENT, "aerial_fh::ring_enqueue {}", reinterpret_cast<void*>(buf));
        return -1;
    }

    return 0;
}

//////////////////////////////////////////////////////////////////////////////////////////////////////////////
//// HARQ Bucket
//////////////////////////////////////////////////////////////////////////////////////////////////////////////

int HarqBucket::getBucketRnti() const {
    return rnti;
}

// Allocate a buffer, add to bucket_map
int HarqBucket::pushBuffer(HarqBuffer * hb_ptr, uint32_t rnti, uint32_t harq_pid, uint64_t cell_id) {
    bool found = false;
    int r_index = (rnti%256)/MAX_BUCKET_ENTRY;
    if(harq_pid >= MAX_HARQ_PID)
        return EINVAL;

    bucket_map[r_index][harq_pid].mlock.lock();

    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(bucket_map[r_index][harq_pid].hb_rnti_v[k] == nullptr)
        {
            bucket_map[r_index][harq_pid].hb_rnti_v[k] = hb_ptr;
            if(hb_ptr->init(rnti, harq_pid, cell_id))
            {
                NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "rnti {} harq_pid {} setBucketInfo error", rnti, harq_pid);
            }
            found = true;
            break;
        }
    }

    bucket_map[r_index][harq_pid].mlock.unlock();

    return found ? 0 : -1;
}

int HarqBucket::getBuffer(HarqBuffer ** hb_ptr, uint32_t rnti, uint32_t harq_pid, uint64_t cell_id) {
    int r_index = (rnti%256)/MAX_BUCKET_ENTRY;
    bool found = false;

    (*hb_ptr) = nullptr;

    if(harq_pid >= MAX_HARQ_PID)
    {
        NVLOGE_FMT(TAG, AERIAL_INVALID_PARAM_EVENT, "Invalid harq_pid: bucket {} rnti {} harq_pid {}", r_index, rnti, harq_pid);
        return EINVAL;
    }

    (*hb_ptr) = nullptr;

    NVLOGD_FMT(TAG, "Looking for HARQ buffer in bucket {} rnti {} harq_pid {}", r_index, rnti, harq_pid);

    bucket_map[r_index][harq_pid].mlock.lock();

    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(
            bucket_map[r_index][harq_pid].hb_rnti_v[k] != nullptr               &&
            bucket_map[r_index][harq_pid].hb_rnti_v[k]->getRnti() == rnti       &&
            bucket_map[r_index][harq_pid].hb_rnti_v[k]->getCellId() == cell_id
        )
        {
            (*hb_ptr) = bucket_map[r_index][harq_pid].hb_rnti_v[k];
            found = true;
        }

        if(found)
            break;
    }

    // auto it = std::find_if(
    //     bucket_map[r_index][harq_pid].hb_rnti_v.begin(), bucket_map[r_index][harq_pid].hb_rnti_v.end(),
    //     [&rnti, &cell_id](HarqBuffer * hb_ptr) {
    //                 return ((hb_ptr != nullptr) && (hb_ptr->getCellId() == cell_id) && (hb_ptr->getRnti() == rnti));
    //             }
    // );

    // if(it != bucket_map[r_index][harq_pid].hb_rnti_v.end()){
    //     (*hb_ptr) = (*it);
    // }

    bucket_map[r_index][harq_pid].mlock.unlock();

    return 0;
}

// Release this exact buffer from bucket_map
int HarqBucket::pullBuffer(HarqBuffer * hb_ptr, bool only_unreferenced) {
    if(hb_ptr == nullptr)
        return EINVAL;
    const uint32_t harq_pid = hb_ptr->getHarqPid();
    if(harq_pid >= MAX_HARQ_PID)
        return EINVAL;
    const int r_index = (hb_ptr->getRnti()%256)/MAX_BUCKET_ENTRY;
    int ret = -1;

    bucket_map[r_index][harq_pid].mlock.lock();
    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(bucket_map[r_index][harq_pid].hb_rnti_v[k] == hb_ptr)
        {
            // joinInFlight() takes its reference under this lock, so a join is either seen here or finds the pointer
            // gone.
            if(only_unreferenced && hb_ptr->getRefCount() > 0)
            {
                ret = 1;
            }
            else
            {
                bucket_map[r_index][harq_pid].hb_rnti_v[k] = nullptr;
                ret = 0;
            }
            break;
        }
    }
    bucket_map[r_index][harq_pid].mlock.unlock();

    return ret;
}

int HarqBucket::orphanIfStale(HarqBuffer * hb_ptr, uint32_t rnti, uint32_t harq_pid, t_ns now, int64_t stale_ns, HqbufStaleInfo & info) {
    if(hb_ptr == nullptr)
        return EINVAL;
    if(harq_pid >= MAX_HARQ_PID)
        return EINVAL;
    // The row comes from the key the caller searched, not from the buffer's own fields (a concurrent release and
    // reuse rewrites those).
    const int r_index = (rnti%256)/MAX_BUCKET_ENTRY;
    int ret = -1;

    bucket_map[r_index][harq_pid].mlock.lock();
    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(bucket_map[r_index][harq_pid].hb_rnti_v[k] == hb_ptr)
        {
            // Check again under the entry lock. A buffer that was released and inserted again has a fresh timestamp
            // (init() runs under this lock), and an idle one is left to the normal reuse path.
            if(hb_ptr->isInUse() && (now - hb_ptr->getTimestampLastUsed()).count() > stale_ns)
            {
                // Copied for the log while the buffer is still ours to read.
                info.sfn = hb_ptr->getSfn();
                info.slot = hb_ptr->getSlot();
                info.age_ms = (now - hb_ptr->getTimestampLastUsed()).count() / 1000000;
                bucket_map[r_index][harq_pid].hb_rnti_v[k] = nullptr;
                // Set under the entry lock: a release that then fails to find this pointer is guaranteed to see it.
                hb_ptr->setOrphaned();
                ret = 0;
            }
            else
            {
                ret = 1;
            }
            break;
        }
    }
    bucket_map[r_index][harq_pid].mlock.unlock();

    return ret;
}

int HarqBucket::claimIdleBuffer(HarqBuffer * hb_ptr, uint32_t rnti, uint32_t harq_pid, uint64_t cell_id) {
    if(hb_ptr == nullptr || harq_pid >= MAX_HARQ_PID)
        return EINVAL;
    const int r_index = (rnti%256)/MAX_BUCKET_ENTRY;
    int ret = -1;

    bucket_map[r_index][harq_pid].mlock.lock();
    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(bucket_map[r_index][harq_pid].hb_rnti_v[k] == hb_ptr)
        {
            // orphanIfStale() unlinks and marks under this lock, so a buffer still found here is not orphaned. Take it only
            // on the idle -> in-use transition: a second claimer, or a buffer recycled into this row (HarqPool::pullBuffer
            // sets in_use before the insert), fails here. The fresh timestamp keeps orphanIfStale() off a claimed buffer.
            if(!hb_ptr->isOrphaned() && hb_ptr->getRnti() == rnti && hb_ptr->getCellId() == cell_id &&
               hb_ptr->trySetInUse())
            {
                hb_ptr->setTimestampLastUsed();
                ret = 0;
            }
            break;
        }
    }
    bucket_map[r_index][harq_pid].mlock.unlock();

    return ret;
}

int HarqBucket::joinInFlight(HarqBuffer * hb_ptr, uint32_t rnti, uint32_t harq_pid, uint64_t cell_id, uint16_t sfn,
                             uint16_t slot, uint8_t pusch_aggr_factor) {
    if(hb_ptr == nullptr || harq_pid >= MAX_HARQ_PID)
        return EINVAL;
    const int r_index = (rnti%256)/MAX_BUCKET_ENTRY;
    int ret = -1;

    bucket_map[r_index][harq_pid].mlock.lock();
    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(bucket_map[r_index][harq_pid].hb_rnti_v[k] == hb_ptr)
        {
            // A buffer still found here is not orphaned and has not been unlinked by a free path. The reference keeps
            // a free path that releases with pullBuffer(hb_ptr, true) from unlinking it.
            if(hb_ptr->isOrphaned() || hb_ptr->getRnti() != rnti || hb_ptr->getCellId() != cell_id ||
               !hb_ptr->isInUse())
            {
                break;
            }
            // No reference: a setup that has not published the buffer yet (its refAdd() comes after setSfnSlot()
            // and its refReset()), or a slot freeing it. Neither may be joined.
            if(hb_ptr->getRefCount() <= 0)
            {
                ret = 1;
                break;
            }
            // Read after the reference check, so these are the publishing setup's values.
            const uint16_t slot_diff = (sfn * 20 + slot) - (hb_ptr->getSfn() * 20 + hb_ptr->getSlot());
            if(hb_ptr->getNumTtiBundled() + slot_diff > pusch_aggr_factor)
            {
                ret = 2;
                break;
            }
            hb_ptr->refAdd();
            hb_ptr->incrementNumTtiBundled(slot_diff);
            ret = 0;
            break;
        }
    }
    bucket_map[r_index][harq_pid].mlock.unlock();

    return ret;
}

int HarqBucket::idleIfUnreferenced(HarqBuffer * hb_ptr) {
    if(hb_ptr == nullptr)
        return EINVAL;
    const uint32_t harq_pid = hb_ptr->getHarqPid();
    if(harq_pid >= MAX_HARQ_PID)
        return EINVAL;
    const int r_index = (hb_ptr->getRnti()%256)/MAX_BUCKET_ENTRY;
    int ret = -1;

    bucket_map[r_index][harq_pid].mlock.lock();
    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(bucket_map[r_index][harq_pid].hb_rnti_v[k] == hb_ptr)
        {
            if(hb_ptr->getRefCount() > 0)
            {
                ret = 1;
            }
            else
            {
                hb_ptr->unsetInUse();
                //Reset the number of TTIs that this HARQ buffer is bundled with. This to start fresh count in the next bundling window.
                hb_ptr->resetNumTtiBundled();
                ret = 0;
            }
            break;
        }
    }
    bucket_map[r_index][harq_pid].mlock.unlock();

    return ret;
}

// Release a buffer, clean from bucket_map
int HarqBucket::pullBuffer(uint32_t rnti, uint32_t harq_pid, uint64_t cell_id) {
    int r_index = (rnti%256)/MAX_BUCKET_ENTRY;
    bool found = false;

    if(harq_pid >= MAX_HARQ_PID)
        return EINVAL;

    bucket_map[r_index][harq_pid].mlock.lock();

    for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++)
    {
        if(
            bucket_map[r_index][harq_pid].hb_rnti_v[k] != nullptr            &&
            bucket_map[r_index][harq_pid].hb_rnti_v[k]->getRnti() == rnti    &&// >= ?
            bucket_map[r_index][harq_pid].hb_rnti_v[k]->getCellId() == cell_id
        )
        {
            bucket_map[r_index][harq_pid].hb_rnti_v[k] = nullptr;
            found = true;
            break;
        }
    }

    bucket_map[r_index][harq_pid].mlock.unlock();

    if(found)
        return 0;
    return -1;
}

//////////////////////////////////////////////////////////////////////////////////////////////////////////////
//// HARQ Pool Manager
//////////////////////////////////////////////////////////////////////////////////////////////////////////////
HarqPoolManager::HarqPoolManager(phydriver_handle _pdh, GpuDevice* _gDev) :
    pdh(_pdh),
    gDev(_gDev)
{
    PhyDriverCtx * pdctx = StaticConversion<PhyDriverCtx>(pdh).get();
    FhProxy * fhproxy = pdctx->getFhProxy();
    id = Time::nowNs().count();

    mf.init(_pdh, std::string("HarqPoolManager"), sizeof(HarqPoolManager));

    // Create HARQ buffer pools for each size
    for(int i = 0; i < MAX_HARQ_POOLS; i++)
    {
        HarqPool* hb_pool = new HarqPool(HARQ_POOL_SIZE[i], pdctx->getMaxHarqPools(), gDev, fhproxy->getFhInstance());
        mf.addGpuRegularSize(hb_pool->getGpuMemSize());
        hb_pool_list.push_back(std::unique_ptr<HarqPool>(hb_pool));
    }

    // Prepare MAX_BUCKET_ENTRY buckets
    for(int i = 0; i < MAX_BUCKET_ENTRY; i++)
    {
        hb_bucket_list.push_back(std::unique_ptr<HarqBucket>(new HarqBucket(i)));
        mf.addCpuRegularSize(sizeof(HarqBucket));
    }
}

HarqPoolManager::~HarqPoolManager()
{
    for(auto& i:hb_pool_list) {
        i.reset(nullptr);
    }
    hb_pool_list.clear();

    for(auto& i:hb_bucket_list) {
        i.reset(nullptr);
    }
    hb_bucket_list.clear();
}

// Allocate a HARQ pool based on size
HarqPool * HarqPoolManager::poolAlloc(size_t buf_size) {
    for(auto it = hb_pool_list.begin(); it != hb_pool_list.end(); ++it)
    {
        if((*it)->getSize() >= buf_size && (*it)->countElements() > 0)
        {
            return (*it).get();
        }
    }
    NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "HARQ buffer pool is empty. buf_size={}", (int)buf_size);
    return nullptr;
}

// Find the right HARQ pool based on size
HarqPool * HarqPoolManager::poolFind(size_t buf_size) {
    for(auto it = hb_pool_list.begin(); it != hb_pool_list.end(); ++it)
    {
        if((*it)->getSize() >= buf_size)
        {
            return (*it).get();
        }
    }
    NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "HARQ buffer pool is not found. buf_size={}", buf_size);
    return nullptr;
}

void HarqPoolManager::checkPoolDepletion(ReleasedHarqBufferInfo& released_harq_buffer_info)
{
    PhyDriverCtx * pdctx = StaticConversion<PhyDriverCtx>(pdh).get();

    if(hb_pool_list[MAX_HARQ_POOLS-1]->countElements()*100/(pdctx->getMaxHarqPools()) < 30)
    {
        std::unique_lock<Mutex> cleanup_guard(cleanup_lock_, std::try_to_lock);
        if(cleanup_guard.owns_lock())
        {
            NVLOGW_FMT(TAG, "Largest sized HARQ pool at less than 30 percent availability. Free all HARQ buffers");
            freeAllHarqBuffers(released_harq_buffer_info);
        }
    }
    else
    {
        if( (hb_pool_list[0]->countElements()*100/pdctx->getMaxHarqPools() < 30) ||
            (hb_pool_list[1]->countElements()*100/pdctx->getMaxHarqPools() < 30) )
        {
            const uint32_t current_hysteresis = hysteresis_.fetch_add(1, std::memory_order_relaxed) + 1;

            if(current_hysteresis < HARQ_CLEANUP_HYSTERESIS)
            {
                NVLOGW_FMT(TAG, "HARQ pool[0/1] at less than 30 percent availability. Hysteresis={}",current_hysteresis);
                return;
            }

            hysteresis_.store(0, std::memory_order_relaxed);

            // An in-progress cleanup already scans all buckets, so do not queue another one.
            std::unique_lock<Mutex> cleanup_guard(cleanup_lock_, std::try_to_lock);
            if(cleanup_guard.owns_lock())
            {
                NVLOGW_FMT(TAG, "HARQ pool[0/1] at less than 30 percent availability. Entering massive cleanup ");
                cleanupHarqBuckets(released_harq_buffer_info);
            }
        }
    }
}

int HarqPoolManager::bucketFindBuffer(HarqBuffer ** hb_ptr, uint32_t rnti, uint32_t harq_pid, uint64_t cell_id) {
    if(hb_bucket_list[rnti%MAX_BUCKET_ENTRY]->getBuffer(hb_ptr, rnti, harq_pid, cell_id))
    {
        NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "No HB found in bucket for rnti {} harq pid {}", rnti, harq_pid);
        return -1;
    }

    return 0;
}

int HarqPoolManager::bucketAllocateBuffer(HarqBuffer ** hb_ptr, size_t buf_size, uint32_t rnti, uint32_t harq_pid, uint8_t* ndi, uint64_t cell_id, bool is_bundled_pdu, uint8_t pusch_aggr_factor, uint16_t sfn, uint16_t slot) {
    bool joined = false;
    HarqPool * hb_pool = nullptr;
    t_ns now = Time::nowNs();
    PhyDriverCtx * pdctx = StaticConversion<PhyDriverCtx>(pdh).get();
    if(buf_size == 0)
        return EINVAL;

    while(1) {
        if(hb_bucket_list[rnti%MAX_BUCKET_ENTRY]->getBuffer(hb_ptr, rnti, harq_pid,cell_id))
        {
            NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "getBuffer error size {}", buf_size);
            return -1;
        }

        // FIXME: in_use is not locked, caller need to make sure there's no multi-thread competition.
        if(
            (*hb_ptr) != nullptr                                                &&
            (*hb_ptr)->isInUse() == false                                       &&
            (
                (*hb_ptr)->getTxCount() >= (*hb_ptr)->getMaxTxCount()                    /* ||
                (now - (*hb_ptr)->getTimestampLastUsed()).count() > MAX_HARQB_NS_BUCKET*/
            )
        )
        {
            NVLOGD_FMT(TAG, "Release expired buffer: {} SFN {}.{} rnti {} hPID {} ndi {} cell_id {}",
                    reinterpret_cast<void*>(*hb_ptr), (*hb_ptr)->getSfn(), (*hb_ptr)->getSlot(), (*hb_ptr)->getRnti(), (*hb_ptr)->getHarqPid(),*ndi, (*hb_ptr)->getCellId());
            bucketReleaseBuffer((*hb_ptr));
            (*hb_ptr) = nullptr;
        }
        else
            break;
    }

    if((*hb_ptr) == nullptr)
    {
        //NVLOGD_FMT(TAG, "hb_bucket_list[{}]->getBuffer(rnti {}, harq_pid {}) ndi == {}", rnti%MAX_BUCKET_ENTRY, rnti, harq_pid, *ndi);
        // Buffer not found in the bucket, need a new buffer
        hb_pool = poolAlloc(buf_size);
        if(hb_pool == nullptr)
        {
            NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "hb_pool is null");
            return -1;
        }

        (*hb_ptr) = hb_pool->pullBuffer();
        if((*hb_ptr) == nullptr)
        {
            NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "pullBuffer error size {}", buf_size);
            return -1;
        }

        if(hb_bucket_list[rnti%MAX_BUCKET_ENTRY]->pushBuffer((*hb_ptr), rnti, harq_pid, cell_id))
        {
            NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "pushBuffer error size {}", buf_size);
            return -1;
        }

        if(*ndi == 0)
        {
            //PHY uses ndi to reset the HARQ buffer to 0s
            *ndi = 1;
            (*hb_ptr)->resetTxCount();

            NVLOGI_FMT_EVT(TAG, AERIAL_CUPHYDRV_API_EVENT, "new buffer resetting the txCount to 0 and NDI=1 for NDI == 0 , hqbuf rnti {} hpid {} cell_id {}",
                        rnti, harq_pid, cell_id);
        }
        (*hb_ptr)->refReset();
        if(is_bundled_pdu)
        {
            (*hb_ptr)->setMaxTxCount( pdctx->getMaxHarqTxCountBundled());
        }
        else
        {
            (*hb_ptr)->setMaxTxCount( pdctx->getMaxHarqTxCountNonBundled());
        }
        //Reset the number of TTIs that this HARQ buffer is bundled with and start fresh count in this bundling window.
        (*hb_ptr)->resetNumTtiBundled();
        (*hb_ptr)->incrementNumTtiBundled(1);
    }
    else
    {
        NVLOGD_FMT(TAG, "hb_bucket_list[{}] found (rnti {}, harq_pid {}) ndi == {}, tx_count = {}",
            rnti%MAX_BUCKET_ENTRY, rnti, harq_pid, *ndi,(*hb_ptr)->getTxCount());

        /* A buffer in use for longer than any PUSCH takes belongs to an aborted slot that never released it. Detach it
           (it goes back to its pool if that slot ever releases it) and give this PUSCH a fresh buffer. */
        if((*hb_ptr)->isInUse() == true && (now - (*hb_ptr)->getTimestampLastUsed()).count() > HQBUF_STALE_IN_USE_NS)
        {
            HarqBuffer * stale = *hb_ptr;
            (*hb_ptr) = nullptr;
            HarqBucket::HqbufStaleInfo info;
            // Check, unlink and mark orphaned in one critical section of the bucket entry. Otherwise the buffer was
            // released meanwhile (and may already belong to someone else), or is no longer stale: never touch it here,
            // just look the key up again.
            const int r = hb_bucket_list[rnti%MAX_BUCKET_ENTRY]->orphanIfStale(stale, rnti, harq_pid, now, HQBUF_STALE_IN_USE_NS, info);
            if(r == 0)
            {
                const uint64_t n = nof_orphaned_buffers.fetch_add(1) + 1;
                NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "SFN {}.{}: orphaning hqbuf rnti {} hpid {} cell_id {} of SFN {}.{}, in use for {} ms (aborted slot); allocating a new one ({} orphaned so far)",
                    sfn, slot, rnti, harq_pid, cell_id, info.sfn, info.slot, info.age_ms, n);
                // The orphan is never freed from here: only a release by its own slot returns it to the pool. A setup
                // that already copied the pointer out of the bucket can't reuse it: claimIdleBuffer() no longer finds it.
                // The slot's keep path marks the buffer idle under the same entry lock (idleIfUnreferenced()): either
                // it finds the buffer gone and its releaseIfOrphaned() sees the mark, or the buffer was already idle
                // here and was not orphaned.
            }
            else
            {
                NVLOGI_FMT(TAG, "SFN {}.{}: stale hqbuf rnti {} hpid {} cell_id {} changed meanwhile ({}); looking it up again",
                    sfn, slot, rnti, harq_pid, cell_id, r > 0 ? "no longer stale" : "released");
            }
            return bucketAllocateBuffer(hb_ptr, buf_size, rnti, harq_pid, ndi, cell_id, is_bundled_pdu, pusch_aggr_factor, sfn, slot);
        }

        /* If the buffer was found in bucket and is still in use - means MAC reusing harq buffer while UL processing still in flight. Cannot honor
           this request as it will lead to race condition. Return failure. */
        const bool in_flight = (*hb_ptr)->isInUse();
        if(!in_flight)
        {
            /* Claim the idle buffer under its bucket-entry lock. getBuffer() dropped that lock: meanwhile another setup may
               have orphaned the buffer, and its own slot then returns it to the pool. Only a buffer that is still in the
               bucket, not orphaned and still idle may be reused; otherwise look the key up again. */
            if(hb_bucket_list[rnti%MAX_BUCKET_ENTRY]->claimIdleBuffer(*hb_ptr, rnti, harq_pid, cell_id) != 0)
            {
                NVLOGI_FMT(TAG, "SFN {}.{}: hqbuf rnti {} hpid {} cell_id {} left the bucket or was taken before reuse; looking it up again",
                    sfn, slot, rnti, harq_pid, cell_id);
                (*hb_ptr) = nullptr;
                return bucketAllocateBuffer(hb_ptr, buf_size, rnti, harq_pid, ndi, cell_id, is_bundled_pdu, pusch_aggr_factor, sfn, slot);
            }
        }
        else
        {
            if(is_bundled_pdu && (*ndi == 0) && ((*hb_ptr)->getSize() >= buf_size))
            {
                /* Join under the bucket-entry lock, where the window is checked too: the previous TTI's slot may be
                   freeing this buffer (it stays in use until it leaves the bucket), and a setup that just inserted it
                   publishes its SFN/slot before its reference. A free sees this reference and keeps the buffer; a
                   buffer gone from the bucket is looked up again; one without a reference is not joined. */
                const int join = hb_bucket_list[rnti%MAX_BUCKET_ENTRY]->joinInFlight(*hb_ptr, rnti, harq_pid, cell_id, sfn, slot, pusch_aggr_factor);
                if(join < 0)
                {
                    NVLOGI_FMT(TAG, "SFN {}.{}: in-flight hqbuf rnti {} hpid {} cell_id {} changed before the bundle join; looking it up again",
                        sfn, slot, rnti, harq_pid, cell_id);
                    (*hb_ptr) = nullptr;
                    return bucketAllocateBuffer(hb_ptr, buf_size, rnti, harq_pid, ndi, cell_id, is_bundled_pdu, pusch_aggr_factor, sfn, slot);
                }
                if(join == 1)
                {
                    NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "Error: MAC reusing hqbuf cur sfn {}.{} rnti {} hpid {} cell_id {} ndi {} while another setup publishes it or its slot frees it. Return failure",
                            sfn, slot, rnti, harq_pid, cell_id, *ndi);
                    return -1;
                }
                if(join == 2)
                {
                    NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "Error: MAC reusing hqbuf cur sfn {}.{} rnti {} hpid {} cell_id {} ndi {} pusch_aggr_factor {} while UL processing in flight outside bundling window. Return failure",
                            sfn, slot, rnti, harq_pid, cell_id, *ndi, pusch_aggr_factor);
                    return -1;
                }
                joined = true;
            }
            else
            {
                NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "Error: MAC reusing hqbuf for SFN {}.{} cur sfn {}.{} rnti {} hpid {} cell_id {} ndi {}  existing buff size {} new buff size {} is_bundled_pdu {} while UL processing in flight. Return failure",
                    (*hb_ptr)->getSfn(), (*hb_ptr)->getSlot(), sfn, slot, rnti, harq_pid, cell_id, *ndi, (*hb_ptr)->getSize(), buf_size, is_bundled_pdu);
                return -1;    
            }
        }
        
        /* If the buffer was found in bucket and is NOT in use and NDI is 1, means MAC trying to reuse the buffer without waiting for harq retx to
           complete. Log a warning and allow reuse. It is not mandated by 3GPP that a HARQ retx has to be completed if there is a CRC error on a TB. */
        if(*ndi == 1)
        {
            if((*hb_ptr)->getSize() < buf_size)
            {
                NVLOGI_FMT_EVT(TAG, AERIAL_CUPHYDRV_API_EVENT, "SFN {}.{}: MAC reusing hqbuf rnti {} hpid {} cell_id {} with NDI=1 and the requested buffer size {}, release the existing HARQ buffer and reallocate a new HARQ buffer", (*hb_ptr)->getSfn(), (*hb_ptr)->getSlot(), rnti, harq_pid, cell_id, buf_size);
                
                // release the existing HARQ buffer
                bucketReleaseBuffer((*hb_ptr));
                (*hb_ptr) = nullptr;
                
                // reallocate a new HARQ buffer
                if(bucketAllocateBuffer(hb_ptr, buf_size, rnti, harq_pid, ndi, cell_id, is_bundled_pdu, pusch_aggr_factor, sfn, slot))
                {
                    NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "bucketAllocateBuffer reallocation returned error");
                    return -1;
                }
            }
            else
            {
                NVLOGI_FMT_EVT(TAG, AERIAL_CUPHYDRV_API_EVENT, "SFN {}.{} Warning: reused buffer resetting the txCount to 0 for NDI == 1, hqbuf rnti {} hpid {} cell_id {}", (*hb_ptr)->getSfn(), (*hb_ptr)->getSlot(), rnti, harq_pid, cell_id);
            }
            (*hb_ptr)->resetTxCount();
            (*hb_ptr)->refReset();
            (*hb_ptr)->resetNumTtiBundled();
            if(is_bundled_pdu)
            {
                (*hb_ptr)->setMaxTxCount( pdctx->getMaxHarqTxCountBundled());
            }
            else
            {
                (*hb_ptr)->setMaxTxCount( pdctx->getMaxHarqTxCountNonBundled());
            }
            (*hb_ptr)->incrementNumTtiBundled(1);
        }
        else if(*ndi == 0) 
        {
            if((*hb_ptr)->getSize() < buf_size) //this is for L2 misconfiguration!!!
            {
                *ndi = 1; 
                bucketReleaseBuffer((*hb_ptr));
                (*hb_ptr) = nullptr;
                
                // reallocate a new HARQ buffer
                if(bucketAllocateBuffer(hb_ptr, buf_size, rnti, harq_pid, ndi, cell_id, is_bundled_pdu, pusch_aggr_factor, sfn, slot))
                {
                    NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "bucketAllocateBuffer reallocation returned error");
                    return -1;
                }
                (*hb_ptr)->resetTxCount();
                (*hb_ptr)->refReset();
                (*hb_ptr)->resetNumTtiBundled();
                (*hb_ptr)->incrementNumTtiBundled(1);
                if(is_bundled_pdu)
                {
                    (*hb_ptr)->setMaxTxCount( pdctx->getMaxHarqTxCountBundled());
                }
                else
                {
                    (*hb_ptr)->setMaxTxCount( pdctx->getMaxHarqTxCountNonBundled());
                }
                NVLOGW_FMT(TAG, "SFN {}.{} Warining: hqbuf rnti {} hpid {} cell_id {} with NDI=0 for retransmission but the requested buffer size {} is larger than the allocated buffer size {} by L2 misconfiguration, new buffer resetting the txCount to 0 and NDI=1 for NDI == 0!", (*hb_ptr)->getSfn(), (*hb_ptr)->getSlot(), rnti, harq_pid, cell_id, buf_size, (*hb_ptr)->getSize());
            }
        }
    }
    
    (*hb_ptr)->increaseTxCount();
    (*hb_ptr)->setTimestampLastUsed();
    (*hb_ptr)->setSfnSlot(sfn, slot);
    (*hb_ptr)->setInUse(); //set in use after every successful allocation
    // The reference publishes the buffer to joinInFlight(), which joins only a buffer that holds one: taken last, after
    // the SFN/slot and the refReset() above, so a joiner never reads stale fields and its reference is never zeroed.
    if(!joined) // joinInFlight() already took this setup's reference
        (*hb_ptr)->refAdd();
    return 0;
}

int HarqPoolManager::bucketReleaseBuffer(HarqBuffer * hb_ptr, bool only_unreferenced) {

    HarqPool * hb_pool = nullptr;
    HarqBucket * hb_bucket = nullptr;

    if(hb_ptr == nullptr)
        return EINVAL;

    // An orphaned buffer has no bucket entry any more (its key now belongs to a replacement buffer): only give it back
    // to its pool.
    if(hb_ptr->isOrphaned())
        return releaseOrphan(hb_ptr);

    // Remove this exact buffer from its bucket
    const int pulled = hb_bucket_list[hb_ptr->getRnti()%MAX_BUCKET_ENTRY]->pullBuffer(hb_ptr, only_unreferenced);
    if(pulled == 1)
    {
        // The next TTI of a bundle joined it after the caller's last refSub(); that slot releases it.
        return 1;
    }
    if(pulled)
    {
        // bucketAllocateBuffer() may have orphaned it after the check above. The mark is set under the bucket-entry
        // lock that this failed pull also took, so it is visible here.
        if(hb_ptr->isOrphaned())
            return releaseOrphan(hb_ptr);
        NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "SFN {}.{} buffer {} not found for rnti {} hpid {} cell_id {}",
            hb_ptr->getSfn(), hb_ptr->getSlot(), reinterpret_cast<void*>(hb_ptr), hb_ptr->getRnti(), hb_ptr->getHarqPid(), hb_ptr->getCellId());
        return -1;
    }
    // Restore buffer into original pool
    hb_pool = poolFind(hb_ptr->getSize());
    if(hb_pool == nullptr)
    {
        NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "poolFind size {}", hb_ptr->getSize());
        return -1;
    }

    if(hb_pool->pushBuffer(hb_ptr))
    {
        NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "pushBuffer error");
        return -1;
    }

    return 0;
}

int HarqPoolManager::releaseOrphan(HarqBuffer * hb_ptr) {
    // The exchange makes a second release of the same orphan a no-op.
    if(!hb_ptr->clearOrphaned())
        return -1;
    HarqPool * hb_pool = poolFind(hb_ptr->getSize());
    if(hb_pool == nullptr || hb_pool->pushBuffer(hb_ptr))
    {
        NVLOGE_FMT(TAG, AERIAL_CUPHYDRV_API_EVENT, "could not return orphaned hqbuf {} (size {}) to its pool", reinterpret_cast<void*>(hb_ptr), hb_ptr->getSize());
        return -1;
    }
    NVLOGI_FMT(TAG, "orphaned hqbuf {} returned to its pool", reinterpret_cast<void*>(hb_ptr));
    return 0;
}

bool HarqPoolManager::releaseIfOrphaned(HarqBuffer * hb_ptr) {
    if(hb_ptr == nullptr || !hb_ptr->isOrphaned() || hb_ptr->getRefCount() > 0)
        return false;
    return bucketReleaseBuffer(hb_ptr) == 0;
}

int HarqPoolManager::idleIfUnreferenced(HarqBuffer * hb_ptr) {
    if(hb_ptr == nullptr)
        return EINVAL;
    return hb_bucket_list[hb_ptr->getRnti()%MAX_BUCKET_ENTRY]->idleIfUnreferenced(hb_ptr);
}

int HarqPoolManager::unsetInUse(HarqBuffer * hb_ptr) {
    if(hb_ptr == nullptr)
        return EINVAL;

    hb_ptr->unsetInUse();

    return 0;
}

int HarqPoolManager::cleanupHarqBuckets(ReleasedHarqBufferInfo& released_harq_buffer_info) {
    HarqBuffer * hb_ptr;
    t_ns now = Time::nowNs();
    uint32_t count = 0;
    for(int hb_idx = 0; hb_idx < MAX_BUCKET_ENTRY; hb_idx++) {
        for(int i=0; i<MAX_BUCKET_ENTRY; i++ ) {
            for(int j=0; j<MAX_HARQ_PID; j++ ) {
                for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++) {
                    hb_ptr = hb_bucket_list[hb_idx]->bucket_map[i][j].hb_rnti_v[k];
                    if(hb_ptr != nullptr)
                    {
                        // FIXME: in_use is not locked, caller need to make sure there's no multi-thread competition.
                        if(hb_ptr->isInUse() == false &&
                            (
                                hb_ptr->getTxCount() >= MAX_HARQ_RE_TX                           ||
                                (now - hb_ptr->getTimestampLastUsed()).count() > MAX_HARQB_NS_BUCKET
                            )
                        )
                        {
                            /*NVLOGD_FMT(TAG, "Clean HARQ buffer rnti {} hpid{} cell_id {} TxCount={}",
                                    hb_ptr->getRnti(), hb_ptr->getHarqPid(), hb_ptr->getCellId(), hb_ptr->getTxCount());*/
                            if(0 == bucketReleaseBuffer(hb_ptr))
                            {
                                ReleasedHarqBuffer released_harq_buffer;
                                released_harq_buffer.rnti = hb_ptr->getRnti();
                                released_harq_buffer.harq_pid = hb_ptr->getHarqPid();
                                released_harq_buffer.sfn = hb_ptr->getSfn();
                                released_harq_buffer.slot = hb_ptr->getSlot();
                                released_harq_buffer.cell_id = hb_ptr->getCellId();
                                released_harq_buffer_info.released_harq_buffer_list.push_back(released_harq_buffer);
                                released_harq_buffer_info.num_released_harq_buffers++;
                            }
                            count++;
                            hb_ptr = nullptr;
                        }
                        /*else
                            NVLOGD_FMT(TAG, "Clean HARQ buffer rnti {} hpid{} cell_id {} TxCount={} time={}",
                                    hb_ptr->getRnti(), hb_ptr->getHarqPid(), hb_ptr->getCellId(), hb_ptr->getTxCount(),
                                    (now - hb_ptr->getTimestampLastUsed()).count());*/

                    }
                }
            }
        }
    }

    NVLOGW_FMT(TAG, " Tried to free {} stale buffers, but only freed {} buffers",count, released_harq_buffer_info.num_released_harq_buffers);
    for(int i = 0; i < MAX_HARQ_POOLS; i++)
        NVLOGW_FMT(TAG, "HARQ pool[{}] has {} buffers",i,hb_pool_list[i]->countElements());
    return 0;
}

void HarqPoolManager::freeAllHarqBuffers(ReleasedHarqBufferInfo& released_harq_buffer_info) {
    HarqBuffer * hb_ptr;
    uint32_t count = 0;

    for(int hb_idx = 0; hb_idx < MAX_BUCKET_ENTRY; hb_idx++) {
        for(int i=0; i<MAX_BUCKET_ENTRY; i++ ) {
            for(int j=0; j<MAX_HARQ_PID; j++ ) {
                for(int k=0; k<MAX_BUCKET_MAP_ENTRIES; k++) {
                    hb_ptr = hb_bucket_list[hb_idx]->bucket_map[i][j].hb_rnti_v[k];
                    if(hb_ptr != nullptr)
                    {
                        // FIXME: in_use is not locked, caller need to make sure there's no multi-thread competition.
                        if(hb_ptr->isInUse() == false)
                        {
                            /*NVLOGD_FMT(TAG, "Clean HARQ buffer rnti {} hpid{} cell_id {} TxCount={}",
                                    hb_ptr->getRnti(), hb_ptr->getHarqPid(), hb_ptr->getCellId(), hb_ptr->getTxCount());*/
                            if(0 == bucketReleaseBuffer(hb_ptr))
                            {
                                ReleasedHarqBuffer released_harq_buffer;
                                released_harq_buffer.rnti = hb_ptr->getRnti();
                                released_harq_buffer.harq_pid = hb_ptr->getHarqPid();
                                released_harq_buffer.cell_id = hb_ptr->getCellId();
                                released_harq_buffer.sfn = hb_ptr->getSfn();
                                released_harq_buffer.slot = hb_ptr->getSlot();
                                released_harq_buffer_info.released_harq_buffer_list.push_back(released_harq_buffer);
                                released_harq_buffer_info.num_released_harq_buffers++;
                            }
                            count++;
                            hb_ptr = nullptr;
                        }
                    }
                }
            }
        }
    }
    NVLOGW_FMT(TAG, " Tried to free {} buffers, but only freed {} buffers ",count, released_harq_buffer_info.num_released_harq_buffers);
    for(int i = 0; i < MAX_HARQ_POOLS; i++)
        NVLOGW_FMT(TAG, "HARQ pool[{}] has {} buffers",i,hb_pool_list[i]->countElements());
}
