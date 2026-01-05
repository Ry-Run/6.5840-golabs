package rsm

import (
	"sync"
	"sync/atomic"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/raft1"
	"6.5840/raftapi"
	"6.5840/tester1"
)

var useRaftStateMachine bool // to plug in another raft besided raft1

type Op struct {
	// Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	Me      int
	Id      int64
	Req     any
	Rep     any
	Term    int
	RepChan chan Op
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	// Your definitions here.
	seq        int64
	noticeChan chan Op
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		seq:          0,
		noticeChan:   make(chan Op, 1),
	}
	if !useRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}

	snapshot := persister.ReadSnapshot()
	if len(snapshot) > 0 {
		rsm.sm.Restore(snapshot)
	}

	go rsm.reader()

	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}

// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {

	// Submit creates an Op structure to run a command through Raft;
	// for example: op := Op{Me: rsm.me, Id: id, Req: req}, where req
	// is the argument to Submit and id is a unique id for the op.

	// your code here
	term, isLeader := rsm.rf.GetState()
	op := Op{
		Me:  rsm.me,
		Id:  atomic.AddInt64(&rsm.seq, 1),
		Req: req, Term: term,
		RepChan: make(chan Op, 1),
	}
	_, term, isLeader = rsm.rf.Start(op)

	checkTerm := term
	killed := false
	for !killed && isLeader && term == checkTerm {
		DPrintf("RSM%v start Submit op=%+v", rsm.me, op)
		select {
		case res, ok := <-op.RepChan:
			// 读取 applyChannel
			if ok {
				DPrintf("RSM%v Submited req=%+v, rep=%+v, Id=%v", rsm.me, res.Req, res.Rep, res.Id)
				return rpc.OK, res.Rep
			}
		case <-rsm.noticeChan:
			killed = true
			DPrintf("RSM%v raft 关闭", rsm.me)
		case <-time.After(time.Second):
			DPrintf("RSM%v read res超时", rsm.me)
			break
		}
		checkTerm, isLeader = rsm.rf.GetState()
	}
	DPrintf("RSM%v 不再是 leader", rsm.me)
	return rpc.ErrWrongLeader, nil // i'm dead, try another server.
}

func (rsm *RSM) reader() {
	defer close(rsm.noticeChan)
	for msg := range rsm.applyCh {
		if msg.CommandValid {
			// 参数和返回值要和 Submit 参数和返回值 相同
			op := msg.Command.(Op)
			rep := rsm.sm.DoOp(op.Req)

			// 检查是否需要快照
			if rsm.checkLogSize() {
				snapshot := rsm.sm.Snapshot()
				rsm.rf.Snapshot(msg.CommandIndex, snapshot)
			}

			// 只有本机发起的请求才需要通知本机的 Submit()。
			// 由于 Op 会经过 gob 序列化，chan 字段在其他节点/重启后会变成 nil；
			// 若在 leader 切换后误向 nil chan 发送，会永久阻塞并导致测试超时。
			if op.RepChan != nil {
				select {
				case op.RepChan <- Op{Me: op.Me, Id: op.Id, Req: op.Req, Rep: rep, Term: op.Term}:
				default:
					// Submit() 可能已超时返回；避免阻塞 reader。
				}
			}
		} else {
			// 快照
			rsm.sm.Restore(msg.Snapshot)
		}
	}
}

// 检查是否需要快照
func (rsm *RSM) checkLogSize() bool {
	return rsm.maxraftstate > 0 && rsm.rf.PersistBytes() > rsm.maxraftstate
}
