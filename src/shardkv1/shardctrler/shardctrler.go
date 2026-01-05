package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

// ShardCtrler for the controller and kv clerk.
type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk

	killed int32 // set by Kill()

	// Your data here.
	ver rpc.Tversion
}

const (
	Cfg     = "cfg"
	NextCfg = "nextCfg"
)

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	// Your code here.
	sck.ver = 0
	return sck
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
	cfg := sck.Query()
	nextCfg, ver := sck.getCfg(NextCfg)

	if cfg == nil || nextCfg == nil {
		return
	}

	sck.ver = ver

	// 意味着上次的 ChangeConfigTo 失败了，现在重试
	if cfg.Num < nextCfg.Num {
		sck.ChangeConfigTo(nextCfg)
	}
}

// Called once by the tester to supply the first configuration.  You
// can marshal ShardConfig into a string using shardcfg.String(), and
// then Put it in the kvsrv for the controller at version 0.  You can
// pick the key to name the configuration.  The initial configuration
// lists shardgrp shardcfg.Gid1 for all shards. 初始配置：所有 shard 都归 shardcfg.Gid1 管
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	// Your code here
	s := cfg.String()
	sck.Put(Cfg, s, 0)
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.  While the controller
// changes the configuration it may be superseded by another
// controller. 旧的ChangeConfigTo没有做完，可能就会来新的，应该避免新的被旧的覆盖 ShardConfig.Num
/**
一个组代表一个 raft 集群，一个 raft 集群负责管理多个 share，需要把归属发生变化的 shard 从旧 group 迁移到新 group

old={"Num":1,"Shards":[1,1,1,1,1,1,1,1,1,1,1,1],"Groups":{"1":["server-1-0","server-1-1","server-1-2"]}}
=> 前 6 个归新增的 group2，后六个依旧归 group1
new={"Num":2,"Shards":[2,2,2,2,2,2,1,1,1,1,1,1],"Groups":{"1":["server-1-0","server-1-1","server-1-2"],"2":["server-2-0","server-2-1","server-2-2"]}}
*/
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	// Your code here.
	// 为了实现 ChangeConfigTo 的容错，先把新配置放进 kv
	if sck.safePutCfg(NextCfg, *new, sck.ver) {
		return
	}

	// 获取旧配置
	old := sck.Query()
	if old == nil {
		return
	}
	moved := 0
	for idx, nGid := range new.Shards {
		if nGid != old.Shards[idx] {
			moved++
		}
	}
	DPrintf("ChangeConfigTo: old=%d new=%d moved=%d groups=%d", old.Num, new.Num, moved, len(new.Groups))

	// 检查组变化
	//var wg sync.WaitGroup
	for idx, nGid := range new.Shards {
		oGid := old.Shards[idx]
		if nGid == oGid {
			continue
		}

		// 并发情况下容易爆炸
		//wg.Add(1)
		//go func(out tester.Tgid, in tester.Tgid, shard shardcfg.Tshid) {
		//	defer wg.Done()
		//	num := new.Num
		//	DPrintf("ShardMove start: shard=%d num=%d from=%d to=%d", shard, num, out, in)
		//	// 旧 shard 归属集群
		//	oGroupClerk := shardgrp.MakeClerk(sck.clnt, old.Groups[out])
		//	// 新 shard 归属集群
		//	nGroupClerk := shardgrp.MakeClerk(sck.clnt, new.Groups[in])
		//	// 1.FreezeShard 旧分片组的分片
		//	state, _ := oGroupClerk.FreezeShard(shard, num)
		//	// 2.InstallShard 到新分片组
		//	nGroupClerk.InstallShard(shard, state, num)
		//	// 3.DeleteShard 旧分片组的分片
		//	oGroupClerk.DeleteShard(shard, num)
		//	DPrintf("ShardMove done: shard=%d num=%d from=%d to=%d", shard, num, out, in)
		//}(oGid, nGid, shardcfg.Tshid(idx))

		num := new.Num
		shard := shardcfg.Tshid(idx)
		// 旧 shard 归属集群
		oGroupClerk := shardgrp.MakeClerk(sck.clnt, old.Groups[oGid])
		// 新 shard 归属集群
		nGroupClerk := shardgrp.MakeClerk(sck.clnt, new.Groups[nGid])
		// 1.FreezeShard 旧分片组的分片
		state, err := oGroupClerk.FreezeShard(shard, num)
		if err != rpc.OK {
			return
		}
		// 2.InstallShard 到新分片组
		err = nGroupClerk.InstallShard(shard, state, num)
		if err != rpc.OK {
			return
		}
		// 3.DeleteShard 旧分片组的分片
		err = oGroupClerk.DeleteShard(shard, num)
		if err != rpc.OK {
			return
		}
	}
	// 4.更新 KV
	//wg.Wait()
	sck.updateCfg(Cfg, *new)
}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	// Your code here.
	if val, _, err := sck.Get(Cfg); err != rpc.ErrNoKey {
		return shardcfg.FromString(val)
	}
	return nil
}

func (sck *ShardCtrler) updateCfg(key string, cfg shardcfg.ShardConfig) {
	DPrintf("updateCfg: key=%v, num=%d groups=%d", key, cfg.Num, len(cfg.Groups))
	s := cfg.String()
	_, version, _ := sck.Get(key)
	sck.Put(key, s, version)
}

// 如果指定的 version 已经 put 过，则返回 true
func (sck *ShardCtrler) safePutCfg(key string, cfg shardcfg.ShardConfig, version rpc.Tversion) bool {
	s := cfg.String()
	err := sck.Put(key, s, version)
	DPrintf("safePutCfg: key=%v, num=%d version=%d, err=%v", key, cfg.Num, version, err)
	if err == rpc.ErrVersion {
		return true
	}
	sck.ver++
	return false
}

func (sck *ShardCtrler) getCfg(key string) (*shardcfg.ShardConfig, rpc.Tversion) {
	if val, ver, err := sck.Get(key); err != rpc.ErrNoKey {
		return shardcfg.FromString(val), ver
	}
	return nil, 0
}
