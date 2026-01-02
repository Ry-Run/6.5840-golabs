/*
Package shardgrp 提供分片复制组（shard group）的工具代码。

一个 shard group 由多台复制服务器组成，通过 Raft 保证一致性，负责服务一部分 shards。
server 文件是 group 中的一个服务器
*/
package shardgrp

import (
	"bytes"
	"sync"
	"sync/atomic"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	"6.5840/tester1"
)

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM
	gid  tester.Tgid

	// Your code here
	KV           map[string]VerAndVal
	mu           sync.Mutex
	lastNum      map[shardcfg.Tshid]shardcfg.Tnum
	freezeShards map[shardcfg.Tshid]bool
}

type VerAndVal struct {
	Val string
	Ver rpc.Tversion
}

func (kv *KVServer) DoOp(req any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// Your code here
	var rep any
	switch t := req.(type) {
	case rpc.GetArgs:
		rep = kv.DoGet(t)
	case rpc.PutArgs:
		rep = kv.DoPut(t)
	case shardrpc.FreezeShardArgs:
		rep = kv.DoFreezeShard(t)
	case shardrpc.InstallShardArgs:
		rep = kv.DoInstallShard(t)
	case shardrpc.DeleteShardArgs:
		rep = kv.DoDeleteShard(t)
	default:
		DPrintf("req type is %v", t)
	}
	return rep
}

func (kv *KVServer) DoGet(req rpc.GetArgs) rpc.GetReply {
	reply := rpc.GetReply{}

	if kv.isFreeze(req.Key) {
		shard := shardcfg.Key2Shard(req.Key)
		DPrintf("DoGet: shard 冻结 key=%s shard=%d", req.Key, shard)
		reply.Err = rpc.ErrWrongGroup
		return reply
	}

	verAndVal, ok := kv.KV[req.Key]
	if !ok {
		reply.Err = rpc.ErrNoKey
		return reply
	}
	reply.Value = verAndVal.Val
	reply.Version = verAndVal.Ver
	reply.Err = rpc.OK
	return reply
}

func (kv *KVServer) DoPut(req rpc.PutArgs) rpc.PutReply {
	reply := rpc.PutReply{}

	if kv.isFreeze(req.Key) {
		shard := shardcfg.Key2Shard(req.Key)
		DPrintf("DoPut: shard 冻结 key=%s shard=%d", req.Key, shard)
		reply.Err = rpc.ErrWrongGroup
		return reply
	}

	verAndVal, ok := kv.KV[req.Key]
	if !ok && req.Version == 0 {
		// key 不存在 && 请求的 version 没有存过
		kv.KV[req.Key] = VerAndVal{req.Value, 1}
		reply.Err = rpc.OK
	} else if !ok && req.Version != 0 {
		// key 不存在 && 请求的 version 存在问题（之前可能存在，但现在不存在）
		reply.Err = rpc.ErrNoKey
	} else if ok && req.Version == verAndVal.Ver {
		// key 存在 && version 匹配
		kv.KV[req.Key] = VerAndVal{req.Value, req.Version + 1}
		reply.Err = rpc.OK
	} else {
		// key 存在 && version 不匹配
		DPrintf("DoPut: ErrVersion key=%s req=%d cur=%d", req.Key, req.Version, verAndVal.Ver)
		reply.Err = rpc.ErrVersion
	}
	return reply
}

func (kv *KVServer) DoFreezeShard(req shardrpc.FreezeShardArgs) shardrpc.FreezeShardReply {
	reply := shardrpc.FreezeShardReply{}
	/**
	重要！！！
	再检查一次 num，因为 lastNum 可能已经被推进了
	*/
	if kv.canProcessShardOp(req.Num, req.Shard) {
		kv.freezeShards[req.Shard] = true
		kv.lastNum[req.Shard] = req.Num
		shardMap := make(map[string]VerAndVal)
		for key, val := range kv.KV {
			if kv.isSameShard(req.Shard, key) {
				shardMap[key] = val
			}
		}
		DPrintf("DoFreezeShard: shard=%d num=%d keys=%d", req.Shard, req.Num, len(shardMap))
		w := new(bytes.Buffer)
		e := labgob.NewEncoder(w)
		e.Encode(shardMap)
		reply.State = w.Bytes()
	} else {
		DPrintf("DoFreezeShard: 忽略旧 num=%d last=%d shard=%d", req.Num, kv.lastNum[req.Shard], req.Shard)
	}
	reply.Err = rpc.OK
	reply.Num = kv.lastNum[req.Shard]
	return reply
}

func (kv *KVServer) DoInstallShard(req shardrpc.InstallShardArgs) shardrpc.InstallShardReply {
	reply := shardrpc.InstallShardReply{}
	/**
	重要！！！
	再检查一次 num，因为 lastNum 可能已经被推进了
	*/
	if kv.canProcessShardOp(req.Num, req.Shard) {
		r := bytes.NewBuffer(req.State)
		d := labgob.NewDecoder(r)
		shardMap := make(map[string]VerAndVal)
		if d.Decode(&shardMap) != nil {
			DPrintf("%v couldn't decode counter", kv.me)
		}

		for key, val := range shardMap {
			kv.KV[key] = val
		}
		DPrintf("DoInstallShard: shard=%d num=%d keys=%d", req.Shard, req.Num, len(shardMap))
		/**
		安装的时候才删除，而不是 DoDeleteShard 时删除
		*/
		kv.lastNum[req.Shard] = req.Num
		delete(kv.freezeShards, req.Shard)
	} else {
		DPrintf("DoInstallShard: 忽略旧 num=%d last=%d shard=%d", req.Num, kv.lastNum[req.Shard], req.Shard)
	}
	reply.Err = rpc.OK
	return reply
}

func (kv *KVServer) DoDeleteShard(req shardrpc.DeleteShardArgs) shardrpc.DeleteShardReply {
	reply := shardrpc.DeleteShardReply{}
	/**
	重要！！！
	再检查一次 num，因为 lastNum 可能已经被推进了
	*/
	shard := req.Shard
	if kv.canProcessShardOp(req.Num, shard) {
		deleted := 0
		for key, _ := range kv.KV {
			if kv.isSameShard(shard, key) {
				delete(kv.KV, key)
				deleted++
			}
		}
		DPrintf("DoDeleteShard: shard=%d num=%d deleted=%d", shard, req.Num, deleted)
		kv.lastNum[shard] = req.Num
	} else {
		DPrintf("DoDeleteShard: 忽略旧 num=%d last=%d shard=%d", req.Num, kv.lastNum[shard], shard)
	}
	reply.Err = rpc.OK
	return reply
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(kv.KV)
	e.Encode(kv.lastNum)
	e.Encode(kv.freezeShards)
	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// data 恢复 Snapshot 到 kv 里
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var kvData map[string]VerAndVal
	var lastNum map[shardcfg.Tshid]shardcfg.Tnum
	var freezeShards map[shardcfg.Tshid]bool
	if d.Decode(&kvData) != nil {
		DPrintf("%v couldn't decode counter", kv.me)
		return
	}
	if d.Decode(&lastNum) != nil || d.Decode(&freezeShards) != nil {
		kv.KV = kvData
		kv.lastNum = make(map[shardcfg.Tshid]shardcfg.Tnum)
		kv.freezeShards = make(map[shardcfg.Tshid]bool)
		return
	}
	kv.KV = kvData
	kv.lastNum = lastNum
	kv.freezeShards = freezeShards
	DPrintf("KVServer%v: KV=%+v", kv.me, kv.KV)
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here
	if kv.isFreezeL(args.Key) {
		reply.Err = rpc.ErrWrongGroup
		return
	}

	err, getRep := kv.rsm.Submit(*args)
	switch err {
	case rpc.OK:
		rep := getRep.(rpc.GetReply)
		reply.Err, reply.Version, reply.Value = rep.Err, rep.Version, rep.Value
	case rpc.ErrWrongLeader:
		reply.Err = err
	}
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here
	if kv.isFreezeL(args.Key) {
		reply.Err = rpc.ErrWrongGroup
		return
	}

	err, putRep := kv.rsm.Submit(*args)
	switch err {
	case rpc.OK:
		rep := putRep.(rpc.PutReply)
		reply.Err = rep.Err
	case rpc.ErrWrongLeader:
		reply.Err = err
	}
}

// Freeze the specified shard (i.e., reject future Get/Puts for this
// shard) and return the key/values stored in that shard.
func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	// Your code here
	if !kv.canProcessShardOpL(args.Num, args.Shard) {
		reply.Err = rpc.OK
		return
	}

	err, freezeRep := kv.rsm.Submit(*args)
	switch err {
	case rpc.OK:
		rep := freezeRep.(shardrpc.FreezeShardReply)
		//shardMap := make(map[string]VerAndVal)
		//kv.mu.Lock()
		//for key, val := range kv.KV {
		//	if kv.isSameShard(args.Shard, key) {
		//		shardMap[key] = val
		//	}
		//}
		//kv.mu.Unlock()
		//w := new(bytes.Buffer)
		//e := labgob.NewEncoder(w)
		//e.Encode(shardMap)
		//reply.State = w.Bytes()
		reply.State = rep.State
		reply.Num = rep.Num
		reply.Err = rep.Err
	case rpc.ErrWrongLeader, rpc.ErrWrongGroup:
		reply.Err = err
	}
}

// Install the supplied state for the specified shard.
func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	// Your code here
	if !kv.canProcessShardOpL(args.Num, args.Shard) {
		reply.Err = rpc.OK
		return
	}

	err, freezeRep := kv.rsm.Submit(*args)
	switch err {
	case rpc.OK:
		rep := freezeRep.(shardrpc.InstallShardReply)
		reply.Err = rep.Err
	case rpc.ErrWrongLeader, rpc.ErrWrongGroup:
		reply.Err = err
	}
}

// Delete the specified shard.
func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	// Your code here
	if !kv.canProcessShardOpL(args.Num, args.Shard) {
		reply.Err = rpc.OK
		return
	}

	err, freezeRep := kv.rsm.Submit(*args)
	switch err {
	case rpc.OK:
		rep := freezeRep.(shardrpc.DeleteShardReply)
		reply.Err = rep.Err
	case rpc.ErrWrongLeader, rpc.ErrWrongGroup:
		reply.Err = err
	}
}

func (kv *KVServer) canProcessShardOp(num shardcfg.Tnum, shard shardcfg.Tshid) bool {
	lastNum := kv.lastNum[shard]
	if num < lastNum {
		return false
	}
	return true
}

func (kv *KVServer) canProcessShardOpL(num shardcfg.Tnum, shard shardcfg.Tshid) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.canProcessShardOp(num, shard)
}

func (kv *KVServer) isSameShard(shard shardcfg.Tshid, key string) bool {
	return shardcfg.Key2Shard(key) == shard
}

func (kv *KVServer) isFreeze(key string) bool {
	shard := shardcfg.Key2Shard(key)
	_, ok := kv.freezeShards[shard]
	return ok
}

func (kv *KVServer) isFreezeL(key string) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.isFreeze(key)
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// StartShardServerGrp starts a server for shardgrp `gid`.
//
// StartShardServerGrp() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(rsm.Op{})

	kv := &KVServer{gid: gid, me: me}
	kv.KV = make(map[string]VerAndVal)
	kv.lastNum = make(map[shardcfg.Tshid]shardcfg.Tnum)
	kv.freezeShards = make(map[shardcfg.Tshid]bool)
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)

	// Your code here
	// 从快照上恢复 KV
	snapshot := persister.ReadSnapshot()
	if len(snapshot) > 0 {
		kv.Restore(snapshot)
	}

	return []tester.IService{kv, kv.rsm.Raft()}
}
