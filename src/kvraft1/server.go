package kvraft

import (
	"bytes"
	"sync/atomic"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/tester1"
)

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM

	// Your definitions here.
	KV map[string]VerAndVal
}

type VerAndVal struct {
	Val string
	Ver rpc.Tversion
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	// Your code here
	var rep any
	switch t := req.(type) {
	case rpc.GetArgs:
		rep = kv.DoGet(t)
	case rpc.PutArgs:
		rep = kv.DoPut(t)
	default:
		DPrintf("req type is %v", t)
	}
	return rep
}

func (kv *KVServer) DoGet(req rpc.GetArgs) rpc.GetReply {
	reply := rpc.GetReply{}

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
		reply.Err = rpc.ErrVersion
	}
	return reply
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	// Snapshot kv 数据
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(kv.KV)
	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
	// data 恢复 Snapshot 到 kv 里
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	if d.Decode(&kv.KV) != nil {
		DPrintf("%v couldn't decode counter", kv.me)
	}
	DPrintf("KVServer%v: KV=%+v", kv.me, kv.KV)
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: getRep.(rpc.GetReply)
	// 防止读到旧数据，因为 get 可能发送到旧 leader 上，新 leader 已经更新了该 key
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
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: putRep.(rpc.PutReply)
	err, putRep := kv.rsm.Submit(*args)
	switch err {
	case rpc.OK:
		rep := putRep.(rpc.PutReply)
		reply.Err = rep.Err
	case rpc.ErrWrongLeader:
		reply.Err = err
	}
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

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})

	kv := &KVServer{me: me}
	kv.KV = make(map[string]VerAndVal)

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.

	// 从快照上恢复 KV
	snapshot := persister.ReadSnapshot()
	if len(snapshot) > 0 {
		kv.Restore(snapshot)
	}
	return []tester.IService{kv, kv.rsm.Raft()}
}
