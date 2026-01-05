/*
Package shardgrp 提供分片复制组（shard group）的工具代码。

一个 shard group 由多台复制服务器组成，通过 Raft 保证一致性，负责服务一部分 shards。
client 文件提供 Get 和 Put 方法操作指定 group 中的服务器。通过 MakeClerk(ck.clnt, servers)
创建一个客户端，Get 和 Put 会挑选 servers 中 leader 服务进行操作
*/
package shardgrp

import (
	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	"6.5840/tester1"
)

type Clerk struct {
	clnt    *tester.Clnt
	servers []string
	// You will have to modify this struct.
	leaderIndex int
}

func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	ck := &Clerk{clnt: clnt, servers: servers}
	return ck
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// Your code here
	args := rpc.GetArgs{Key: key}
	reply := rpc.GetReply{}

	len0 := len(ck.servers)
	index := ck.leaderIndex
	for {
		ok := ck.clnt.Call(ck.servers[ck.leaderIndex], "KVServer.Get", &args, &reply)
		if ok && reply.Err != rpc.ErrWrongLeader {
			DPrintf("Clerk.Get: key=%s err=%v leader=%d", key, reply.Err, ck.leaderIndex)
			break
		}
		ck.leaderIndex = (ck.leaderIndex + 1) % len0
		// 查询了一轮都没找到 leader，直接返回 ErrWrongGroup
		/**
		shardkv 客户端获取到配置，然后创建 clerk，但是配置随后又发生了变更，新配置把 servers 删掉了，就会使得这里一直卡在循环，
		返回 ErrWrongGroup，让 shard 客户端重新查询配置
		*/
		if index == ck.leaderIndex {
			DPrintf("Clerk.Get: 无 leader，返回 ErrWrongGroup key=%s", key)
			return "", 0, rpc.ErrWrongGroup
		}
	}

	return reply.Value, reply.Version, reply.Err
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// Your code here
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	reply := rpc.PutReply{}
	var err rpc.Err

	initial := true
	len0 := len(ck.servers)
	index := ck.leaderIndex
	for {
		ok := ck.clnt.Call(ck.servers[ck.leaderIndex], "KVServer.Put", &args, &reply)
		if ok && reply.Err != rpc.ErrWrongLeader {
			DPrintf("Clerk.Put: key=%s err=%v leader=%d", key, reply.Err, ck.leaderIndex)
			break
		}

		/**
		1.分区：可能需要请求其他 serve
		2.响应丢失：
			(1) 网络问题，本次响应丢失
			(2) leader 分区响应丢失，leader submit put 操作，并且 raft 也在这个日志上达成一致了，但是在 doOp 时突然挂了，接着后面的 get 请求到其他服务器发现 version 不对
		*/
		initial = false
		ck.leaderIndex = (ck.leaderIndex + 1) % len0
		// 查询了一轮都没找到 leader，直接返回 ErrWrongGroup
		/**
		shardkv 客户端获取到配置，然后创建 clerk，但是配置随后又发生了变更，新配置把 servers 删掉了，就会使得这里一直卡在循环，
		返回 ErrWrongGroup，让 shard 客户端重新查询配置
		*/
		if index == ck.leaderIndex {
			DPrintf("Clerk.Put: 无 leader，返回 ErrWrongGroup key=%s", key)
			return rpc.ErrWrongGroup
		}
		//time.Sleep(50 * time.Millisecond)
	}

	if !initial && reply.Err == rpc.ErrVersion {
		err = rpc.ErrMaybe
	} else {
		err = reply.Err
	}
	return err
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	// Your code here
	args := shardrpc.FreezeShardArgs{s, num}
	reply := shardrpc.FreezeShardReply{}

	len0 := len(ck.servers)
	start := ck.leaderIndex
	for {
		ok := ck.clnt.Call(ck.servers[ck.leaderIndex], "KVServer.FreezeShard", &args, &reply)
		if ok && reply.Err != rpc.ErrWrongLeader {
			break
		}
		ck.leaderIndex = (ck.leaderIndex + 1) % len0
		if ck.leaderIndex == start {
			// 所有服务器都没能给出非 ErrWrongLeader 的回复（可能是无 leader 或组已下线）。
			DPrintf("FreezeShard: 无 leader，返回 ErrWrongGroup shard=%d num=%d", s, num)
			return nil, rpc.ErrWrongGroup
		}
	}
	DPrintf("FreezeShard: shard=%d num=%d err=%v", s, num, reply.Err)
	return reply.State, reply.Err
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	// Your code here
	args := shardrpc.InstallShardArgs{s, state, num}
	reply := shardrpc.InstallShardReply{}

	len0 := len(ck.servers)
	start := ck.leaderIndex
	for {
		ok := ck.clnt.Call(ck.servers[ck.leaderIndex], "KVServer.InstallShard", &args, &reply)
		if ok && reply.Err != rpc.ErrWrongLeader {
			break
		}
		ck.leaderIndex = (ck.leaderIndex + 1) % len0
		if ck.leaderIndex == start {
			DPrintf("InstallShard: 无 leader，返回 ErrWrongGroup shard=%d num=%d", s, num)
			return rpc.ErrWrongGroup
		}
	}
	DPrintf("InstallShard: shard=%d num=%d err=%v", s, num, reply.Err)
	return reply.Err
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	// Your code here
	args := shardrpc.DeleteShardArgs{s, num}
	reply := shardrpc.DeleteShardReply{}

	len0 := len(ck.servers)
	start := ck.leaderIndex
	for {
		ok := ck.clnt.Call(ck.servers[ck.leaderIndex], "KVServer.DeleteShard", &args, &reply)
		if ok && reply.Err != rpc.ErrWrongLeader {
			break
		}
		ck.leaderIndex = (ck.leaderIndex + 1) % len0
		if ck.leaderIndex == start {
			DPrintf("DeleteShard: 无 leader，返回 ErrWrongGroup shard=%d num=%d", s, num)
			return rpc.ErrWrongGroup
		}
	}
	DPrintf("DeleteShard: shard=%d num=%d err=%v", s, num, reply.Err)
	return reply.Err
}
