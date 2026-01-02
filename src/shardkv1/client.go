/*
Package shardkv 是使用切片集群的客户端，Get、Put 先从配置服务器获取最新的配置，
然后算出 key 在哪个切片组，最后创建一个访问指定组的客户端，操作组中的服务
*/
package shardkv

//
// client code to talk to a sharded key/value service.
//
// the client uses the shardctrler to query for the current
// configuration and find the assignment of shards (keys) to groups,
// and then talks to the group that holds the key's shard.
//

import (
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

type Clerk struct {
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler
	// You will have to modify this struct.
}

// The tester calls MakeClerk and passes in a shardctrler so that
// client can call it's Query method
func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	ck := &Clerk{
		clnt: clnt,
		sck:  sck,
	}
	// You'll have to add code here.
	return ck
}

// Get a key from a shardgrp.  You can use shardcfg.Key2Shard(key) to
// find the shard responsible for the key and ck.sck.Query() to read
// the current configuration and lookup the servers in the group
// responsible for key.  You can make a clerk for that group by
// calling shardgrp.MakeClerk(ck.clnt, servers).
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// You will have to modify this function.
	for {
		cfg := ck.sck.Query()
		if cfg == nil {
			DPrintf("Get: cfg=nil key=%s", key)
			continue
		}
		shard := shardcfg.Key2Shard(key)
		_, servers, ok := cfg.GidServers(shard)
		if !ok {
			DPrintf("Get: gid 缺失 key=%s shard=%d cfg=%d", key, shard, cfg.Num)
			continue
		}
		clerk := shardgrp.MakeClerk(ck.clnt, servers)
		val, ver, err := clerk.Get(key)
		if err != rpc.ErrWrongGroup {
			return val, ver, err
		}
		DPrintf("Get: ErrWrongGroup key=%s shard=%d cfg=%d", key, shard, cfg.Num)
	}
}

// Put a key to a shard group.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	var res rpc.Err
	initial := true
	for {
		cfg := ck.sck.Query()
		if cfg == nil {
			DPrintf("Put: cfg=nil key=%s", key)
			continue
		}
		shard := shardcfg.Key2Shard(key)
		_, servers, ok := cfg.GidServers(shard)
		if !ok {
			DPrintf("Put: gid 缺失 key=%s shard=%d cfg=%d", key, shard, cfg.Num)
			continue
		}
		clerk := shardgrp.MakeClerk(ck.clnt, servers)
		err := clerk.Put(key, value, version)
		if err != rpc.ErrWrongGroup {
			res = err
			break
		}
		DPrintf("Put: ErrWrongGroup key=%s shard=%d cfg=%d", key, shard, cfg.Num)
		// clerk.Put 会请求一轮，这一轮可能会 put 成功但响应丢失了
		initial = false
	}

	/**
	重要!!!
	*/
	if !initial && res == rpc.ErrVersion {
		res = rpc.ErrMaybe
	}

	return res
}
