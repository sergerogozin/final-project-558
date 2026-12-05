import hashlib
from bisect import bisect_left
import time
from mpi4py import MPI
import random
import statistics


comm = MPI.COMM_WORLD
rank = comm.Get_rank()
size = comm.Get_size()


TAG_PUT = 1
TAG_GET = 2
TAG_RESET = 3
TAG_GET_STATS = 4
TAG_SHUTDOWN = 99


token_ring = []
token_node_map = {}


preference_list_length = 5

node_write_history = []


node_info = {
    'id': f'node-{rank}',
    'token': None,
    'is_online': True
}

vnode_stores = {}


def get(vnode_id, key):
    if vnode_id not in vnode_stores:
        return None

    store = vnode_stores[vnode_id]
    if key not in store:
        return None
    else: 
        return list(store[key])


def put(vnode_id, key, obj, context): 
    if vnode_id not in vnode_stores:
        vnode_stores[vnode_id] = {}

    store = vnode_stores.get(vnode_id)

    if key not in store:
        store[key] = [ {"data": obj, "context": context} ]
        return store[key]
    
    filtered_entries = []
    should_store_new = True
    
    for entry in store[key]:
        outcome = compare_clocks(entry['context'], context)

        if outcome == 'clock2 is descendant' or outcome == 'same':
            continue
        elif outcome == 'clock1 is descendant':
            should_store_new = False
            filtered_entries.append(entry)
        else:
            filtered_entries.append(entry)

    if should_store_new:
        filtered_entries.append({
            'data': obj,
            'context': context
        })
        
    store[key] = filtered_entries
    return store[key]


def advance_clock(vnode_id, context, max_clock_len=None): 
    if not context:
        return [ (vnode_id, 1) ]

    updated_context = []
    found = False

    for pair in context:
        if pair[0] == vnode_id:
            updated_context.append( (pair[0], pair[1] + 1) )
            found = True
        else: 
            updated_context.append(pair)
    
    if not found:
        updated_context.append( (vnode_id, 1) )

    if max_clock_len is not None and max_clock_len > 0:
        if len(updated_context) > max_clock_len:
            len_difference = len(updated_context) - max_clock_len
            updated_context = updated_context[len_difference:]

    return updated_context


def compare_clocks(clock1, clock2):
    clock2_is_descendant = is_descendant(clock1, clock2)
    clock1_is_descendant = is_descendant(clock2, clock1)

    if clock1_is_descendant and clock2_is_descendant:
        return 'same'
    elif clock1_is_descendant:
        return 'clock1 is descendant'
    elif clock2_is_descendant:
        return 'clock2 is descendant'
    else:
        return 'concurrent'


def is_descendant(ancestor_clock, descendant_clock):
    ancestor_map = dict(ancestor_clock or [])
    descendant_map = dict(descendant_clock or [])

    for vnode_id, count in ancestor_map.items():
        if vnode_id not in descendant_map:
            return False
        if count > descendant_map[vnode_id]:
            return False

    return True


def get_preference_start_end(key):
    key_token = convert_to_token(key)
    
    #this is the index of the coordinator token
    index = bisect_left(token_ring, key_token) % len(token_ring)
    start = index

    counter = 0
    while counter < preference_list_length:
        #wraps around back to 0 if goes over the length of the token_ring list
        index = (index + 1) % len(token_ring)
        counter += 1
    
    end = index

    return [ start, end ]


def get_preference_ids(key):
    key_token = convert_to_token(key)
    
    #this is the index of the coordinator token
    index = bisect_left(token_ring, key_token) % len(token_ring)
    
    preference_node_ids = []

    while len(preference_node_ids) < preference_list_length:
        token = token_ring[index]        
        preference_node_ids.append(token_node_map[token])

        #wraps around back to 0 if goes over the length of the token_ring list
        index = (index + 1) % len(token_ring)
    
    return preference_node_ids


def convert_to_token(key):
    key_bytes = key.encode('utf-8')
    hashed_key = hashlib.md5(key_bytes, usedforsecurity=False).digest()
    return int.from_bytes(hashed_key, byteorder='big', signed=False)


def initialize_token_ring_and_map(vnodes_per_rank):    
    token_ring.clear()
    token_node_map.clear()
    vnode_stores.clear()
    
    for i in range(1, size): 
        for j in range(vnodes_per_rank):
            vnode_id = f"node-{i}-v{j}"
            vnode_token = convert_to_token(vnode_id)

            token_ring.append(vnode_token)
            token_node_map[vnode_token] = {
                "node_rank": i,
                "vnode_id": vnode_id
            }

            vnode_stores[vnode_id] = {}

    token_ring.sort()


def run_storage_node():
    while True:
        status = MPI.Status()
        payload = comm.recv(source=0, tag=MPI.ANY_TAG, status=status)
        tag = status.Get_tag()

        if tag == TAG_SHUTDOWN:
            break
        elif tag == TAG_PUT:
            context = advance_clock(payload.get("vnode_id"), payload.get("context"), payload.get("max_clock_len"))
            entries = put(payload["vnode_id"], payload['key'], payload['obj'], context)
            
            comm.send({
                'ok': True,
                'vnode_id': payload["vnode_id"],
                'context': context,
                'versions': entries,
            }, dest=0, tag=TAG_PUT)  
        elif tag == TAG_GET_STATS:
            max_num_versions = 0
            key = payload.get("key")

            for vnode_id in vnode_stores:
                store = vnode_stores[vnode_id]

                if key in store:
                    max_num_versions = max(max_num_versions, len(store[key]))
            
            comm.send({'ok': True, 'max_num_versions': max_num_versions}, dest=0, tag=TAG_GET_STATS)
        elif tag == TAG_RESET:
            vnode_stores.clear()
            comm.send({'ok': True}, dest=0, tag=TAG_RESET)



def run_driver_node(num_writes, vnodes_per_rank, max_clock_len=None, experiment=1):
    if size < 2:
        raise RuntimeError("Need at least 2 MPI ranks: 1 driver + >=1 storage node(s).")

    initialize_token_ring_and_map(vnodes_per_rank)

    test_key = "test-key"
    start_index, end_index = get_preference_start_end(test_key)

    running_time_ms = 0
    
    context = None
    for i in range(num_writes):
        #randomly picks a non-preffered token
        #the randomness simulates node outages from coordinator node up to selected node exclusivly 
        random_int = None
        found_nonpreferred_token_index = False

        while not found_nonpreferred_token_index:
            random_int = random.randint(0, len(token_ring) - 1)

            if start_index < end_index:
                if random_int < start_index or end_index < random_int:
                    found_nonpreferred_token_index = True
            else:
                if end_index < random_int and random_int < start_index:
                    found_nonpreferred_token_index = True 

        token = token_ring[random_int]
        
        token_entry = token_node_map[token]
        node_rank = token_entry["node_rank"]
        vnode_id = token_entry["vnode_id"]

        #times the write
        start = time.perf_counter()
        reply = comm.sendrecv(
            {
                "key": test_key,
                "vnode_id": vnode_id,
                "obj": f"val-{i}",
                "context": context,
                "max_clock_len": max_clock_len
            },
            dest=node_rank,
            sendtag=TAG_PUT,
            source=node_rank,
            recvtag=TAG_PUT,
        )
        running_time_ms += (time.perf_counter() - start) * 1000

        if reply is not None and reply.get("ok"):
            context = reply["context"]

    print(
        f"Completed {num_writes} writes in {running_time_ms:.2f} ms"
    )
    
    max_num_versions = 0
    
    if experiment == 2:
        for rank in range(1, size):
            reply = comm.sendrecv(
                {
                    "key": test_key
                },
                dest=rank,
                sendtag=TAG_GET_STATS,
                source=rank,
                recvtag=TAG_GET_STATS,
            )

            if reply is not None and reply.get("ok"):
                max_num_versions = max(max_num_versions, reply["max_num_versions"])
    
    if experiment == 1:
        return running_time_ms
    else:
        return max_num_versions


def node_id_to_rank(node_id):
    return int(node_id.split('-')[1])


def reset_storage_nodes():
    for node_rank in range(1, size):
        reply = comm.sendrecv(
            None,
            dest=node_rank,
            sendtag=TAG_RESET,
            source=node_rank,
            recvtag=TAG_RESET,
        )

        if reply is not None and not reply.get("ok"):
            print('error')


if rank > 0:
    run_storage_node()
else:
    num_of_runs = 500

    #experiment 1
    #payload and latency overhead
    control_times = []
    for i in range(num_of_runs):
        control_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=5000, max_clock_len=10)) 
        reset_storage_nodes()       
    
        i += 1

    control_times_mean = statistics.mean(control_times)
    control_times_median = statistics.median(control_times)
    
    # control_payloads = []
    # control_payloads_mean = None
    # control_payloads_median = None

    ex_1_times = []
    for i in range(num_of_runs):
        ex_1_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=5000))
        reset_storage_nodes()        

        i += 1

    ex_1_times_mean = statistics.mean(ex_1_times)
    ex_1_times_median = statistics.median(ex_1_times)

    print('\n===Experiment 1: Payload and Latency Overhead===')
        
    print("\nControl (max_clock_len=10)")
    print(f'Mean Running Time: {control_times_mean:.2f} ms')
    print(f'Median Running Time: {control_times_median:.2f} ms')
    #print(f'Final Payload Size: {}')
    
    print("\nUnbounded (max_clock_len=None)")
    print(f'Mean Running Time: {ex_1_times_mean:.2f} ms')
    print(f'Median Running Time: {ex_1_times_median:.2f} ms')
    # print(f'Final Payload Size: {}')


    control_max_versions = []
    for i in range(num_of_runs):
        control_max_versions.append(run_driver_node(num_writes=5000, vnodes_per_rank=50, max_clock_len=10, experiment=2)) 
        reset_storage_nodes()       
    
        i += 1

    ex_2_max_versions = []
    for i in range(num_of_runs):
        ex_2_max_versions.append(run_driver_node(num_writes=5000, vnodes_per_rank=50, experiment=2)) 
        reset_storage_nodes()       
    
        i += 1
    




    print("\n=== Experiment 2: Sibling Versions===")
    print("\nControl (max_clock_len=10)")
    print(f'Max concurrent versions on a single node: {max(control_max_versions)}')

    print("\nUnbounded (max_clock_len=None)")
    print(f'Max concurrent versions on a single node: {max(ex_2_max_versions)}')




# if rank != 0:
#     run_storage_node()
# else:
#         control_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=5000, max_clock_len=10))
    
#         ex_1_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=5000))

#     i += 1





# for i in range(num_of_runs):
#     if rank == 0:
#         control_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=5000, max_clock_len=10))
    
#         ex_1_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=5000))
#     else:
#         run_storage_node()
    
#     i += 1










# for i in range(num_of_runs):
#     if __name__ == "__main__":
#         if rank == 0:
#             control_times.append(run_driver_node(num_writes=50, vnodes_per_rank=5000, max_clock_len=10))
#         else:
#             run_storage_node()
    
#     i += 1




# for i in range(num_of_runs):
#     if __name__ == "__main__":
#         if rank == 0:
#             ex_1_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=5000))
#         else:
#             run_storage_node()
    
#     i += 1

#if rank == 0:



#experiment 2
#number of object versions

# control_max_num_versions = []
# control_max_num_versions_mean = None
# control_max_num_versions_median = None

# for i in range(num_of_runs):
#     if rank == 0:
#         control_times.append(run_driver_node(num_writes=5000, vnodes_per_rank=50, max_clock_len=10, experiment=2))
    
#     i += 1