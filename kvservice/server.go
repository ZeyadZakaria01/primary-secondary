package kvservice

import (
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"strconv"
	"sync"
	"syscall"
	"sysmonitor"
	"time"
)

// Debugging
const Debug = 1

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug > 0 {
		n, err = fmt.Printf(format, a...)
	}
	return
}

type KVServer struct {
	l           net.Listener
	dead        bool // for testing
	unreliable  bool // for testing
	id          string
	monitorClnt *sysmonitor.Client
	view        sysmonitor.View
	done        sync.WaitGroup
	finish      chan interface{}

	// TODO: Add your declarations here.
	mp  map[string]string  // key-value store
	seq map[string]Tracker // key = client id, value = {SeqNumber, LastResp}
	mu  sync.Mutex
}

func (server *KVServer) Put(args *PutArgs, reply *PutReply) error {
	// TODO: Your code here.
	DPrintf("Starting Put in %v\n", server.id)
	DPrintf("Putting key: %v value: %v\n", args.Key, args.Value)

	// Exclusive access to map & seq
	server.mu.Lock()
	defer server.mu.Unlock()

	// Handles duplicates
	tracker, ok := server.seq[args.Id]
	if ok && tracker.SeqNumber == args.Seq {
		reply.PreviousValue = tracker.LastResp
		reply.Err = OK
		DPrintf("Duplicate request\n")
	} else {
		// Not duplicate - Normal Response
		if args.DoHash {
			oldValue, ok := server.mp[args.Key]
			if !ok {
				oldValue = ""
			}
			h := hash(oldValue + args.Value)
			server.mp[args.Key] = strconv.Itoa(int(h))
			reply.PreviousValue = oldValue
		} else {
			server.mp[args.Key] = args.Value
		}
		// Forward request to Backup
		replyBackup := &PutReply{}
		DPrintf("Connecting to Backup\n")
		for server.id == server.view.Primary &&
			server.view.Backup != "" &&
			!call(server.view.Backup, "KVServer.Put", args, replyBackup) &&
			replyBackup.Err != OK {

			time.Sleep(sysmonitor.PingInterval)
			server.view, _ = server.monitorClnt.Get()

			DPrintf("Retrying to connect to Backup\n")
		}
		tracker.SeqNumber = args.Seq
		tracker.LastResp = reply.PreviousValue
		server.seq[args.Id] = tracker
		reply.Err = OK
	}

	DPrintf("Map after update: %v\n", server.mp)
	DPrintf("Ending Put in %v\n", server.id)

	return nil
}

func (server *KVServer) Get(args *GetArgs, reply *GetReply) error {
	// TODO: Your code here.

	DPrintf("Starting Get in %v\n", server.id)
	DPrintf("Getting key: %v\n", args.Key)

	// Backup rejects a direct client request!
	if server.id != server.view.Primary {
		server.view, _ = server.monitorClnt.Get()
		reply.Err = ErrWrongServer

		DPrintf("Wrong server\n")
		return nil
	}

	// Exclusive access to map & seq
	server.mu.Lock()
	defer server.mu.Unlock()

	// Handles duplicates
	tracker, ok := server.seq[args.Id]
	if ok && tracker.SeqNumber == args.Seq {
		reply.Value = tracker.LastResp
		reply.Err = OK
		DPrintf("Duplicate request\n")
	} else {
		// Not duplicate - Normal Response
		value, ok := server.mp[args.Key]
		if !ok {
			value = ""
			reply.Err = ErrNoKey
		}
		tracker.SeqNumber = args.Seq
		tracker.LastResp = value
		server.seq[args.Id] = tracker

		// Forward request to Backup
		replyBackup := &GetReply{}
		for server.id == server.view.Primary &&
			server.view.Backup != "" &&
			!call(server.view.Backup, "KVServer.Get", args, replyBackup) &&
			replyBackup.Err != OK {

			server.view, _ = server.monitorClnt.Get()
			time.Sleep(sysmonitor.PingInterval)

			DPrintf("Retrying to connect to Backup\n")
		}
		reply.Value = value
	}

	DPrintf("reply.Value: %v\n", reply.Value)
	DPrintf("Ending Get in %v\n", server.id)
	return nil
}

// TODO
func (server *KVServer) Transfer(args *TransferArgs, reply *TransferReply) error {
	view, _ := server.monitorClnt.Get()
	server.view = view

	DPrintf("Starting Transfer in %v\n", server.id)

	// Exclusive access to map & seq
	server.mu.Lock()
	defer server.mu.Unlock()
	// Update map & seq
	server.mp = args.Mp
	server.seq = args.Seq

	DPrintf("Ending Transfer in %v\n", server.id)
	return nil
}

// ping the viewserver periodically.
func (server *KVServer) tick() {

	// This line will give an error initially as view and err are not used.
	view, err := server.monitorClnt.Ping(server.view.Viewnum)

	// TODO: Your code here.
	if err != nil {
		log.Fatal(err)
	}

	DPrintf("Starting tick in %v\n", server.id)
	DPrintf("Old view: %v\n", server.view)
	DPrintf("New view: %v\n", view)

	if view.Viewnum != server.view.Viewnum && server.id == view.Primary && view.Backup != "" {
		DPrintf("Transferring data to Backup\n")
		args := &TransferArgs{}
		args.Mp = server.mp
		args.Seq = server.seq
		call(view.Backup, "KVServer.Transfer", args, nil)
	}
	server.view = view

	DPrintf("Ending tick in %v\n", server.id)
}

// tell the server to shut itself down.
// please do not change this function.
func (server *KVServer) Kill() {
	server.dead = true
	server.l.Close()
}

func StartKVServer(monitorServer string, id string) *KVServer {
	server := new(KVServer)
	server.id = id
	server.monitorClnt = sysmonitor.MakeClient(id, monitorServer)
	server.view = sysmonitor.View{}
	server.finish = make(chan interface{})

	// TODO: Add your server initializations here
	// ==================================
	server.mp = make(map[string]string)
	server.seq = make(map[string]Tracker)
	// ==================================

	rpcs := rpc.NewServer()
	rpcs.Register(server)

	os.Remove(server.id)
	l, e := net.Listen("unix", server.id)
	if e != nil {
		log.Fatal("listen error: ", e)
	}
	server.l = l

	// please do not change any of the following code,
	// or do anything to subvert it.

	go func() {
		for !server.dead {
			conn, err := server.l.Accept()
			if err == nil && !server.dead {
				if server.unreliable && (rand.Int63()%1000) < 100 {
					// discard the request.
					conn.Close()
				} else if server.unreliable && (rand.Int63()%1000) < 200 {
					// process the request but force discard of reply.
					c1 := conn.(*net.UnixConn)
					f, _ := c1.File()
					err := syscall.Shutdown(int(f.Fd()), syscall.SHUT_WR)
					if err != nil {
						fmt.Printf("shutdown: %v\n", err)
					}
					server.done.Add(1)
					go func() {
						rpcs.ServeConn(conn)
						server.done.Done()
					}()
				} else {
					server.done.Add(1)
					go func() {
						rpcs.ServeConn(conn)
						server.done.Done()
					}()
				}
			} else if err == nil {
				conn.Close()
			}
			if err != nil && !server.dead {
				fmt.Printf("KVServer(%v) accept: %v\n", id, err.Error())
				server.Kill()
			}
		}
		DPrintf("%s: wait until all request are done\n", server.id)
		server.done.Wait()
		// If you have an additional thread in your solution, you could
		// have it read to the finish channel to hear when to terminate.
		close(server.finish)
	}()

	server.done.Add(1)
	go func() {
		for !server.dead {
			server.tick()
			time.Sleep(sysmonitor.PingInterval)
		}
		server.done.Done()
	}()

	return server
}
