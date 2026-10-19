package kvraft

import (
	"sync"
	"sync/atomic"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	tester "6.5840/tester1"
	// "github.com/gostaticanalysis/nilerr"
)

type ValueVersionPair struct {
	Value   string
	Version rpc.Tversion
}

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM

	// Your definitions here.
	mu          sync.Mutex
	keyValueMap map[string]ValueVersionPair
}

type DoOpResponseType struct{
	rpcResponse rpc.Err
	vkMap ValueVersionPair	
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	switch req := req.(type) {
	case string:
		//is GET
		k := req
		kv.mu.Lock()
		vkMap, ok := kv.keyValueMap[k]
		kv.mu.Unlock()

		if !ok{
			return DoOpResponseType{rpc.ErrNoKey, ValueVersionPair{}}
		}

		return DoOpResponseType{rpc.OK, vkMap}
		
	case rpc.PutArgs:
		//is PUT
		kv.mu.Lock()
		defer kv.mu.Unlock()

		vkMap, ok := kv.keyValueMap[req.Key]
		
		// empty key and wrong version because it though it had a certain version but it didnt exist actually
		if !ok && req.Version!=0{
			return DoOpResponseType{rpc.ErrNoKey, ValueVersionPair{}}	
		}
		
		if vkMap.Version != req.Version{
			return DoOpResponseType{rpc.ErrVersion, ValueVersionPair{vkMap.Value, vkMap.Version}}
		}

		// add it
		kv.keyValueMap[req.Key] = ValueVersionPair{req.Value, req.Version+1}
		return DoOpResponseType{rpc.OK, ValueVersionPair{req.Value, req.Version+1}}

	default:
		return nil
	}
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	return nil
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Submit returns rpc.Response(ok or ErrWrongLeader), res
	rpcRes, res  := kv.rsm.Submit(args.Key)
	if rpcRes != rpc.OK{
		reply.Err=rpcRes
		return
	}

	// GET went through, check what it got
	reply.Err=res.(DoOpResponseType).rpcResponse
	reply.Value=res.(DoOpResponseType).vkMap.Value
	reply.Version=res.(DoOpResponseType).vkMap.Version
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	rpcRes, res  := kv.rsm.Submit(*args)
	if rpcRes != rpc.OK{
		reply.Err=rpcRes
		return
	}

	reply.Err=res.(DoOpResponseType).rpcResponse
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


	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	kv.keyValueMap = make(map[string]ValueVersionPair)
	kv.mu = sync.Mutex{}
	
	return []tester.IService{kv, kv.rsm.Raft()}
}
