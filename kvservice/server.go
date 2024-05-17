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
const Debug = 0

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
	mp      map[string]string     // key = Key, val = Value
	tracker map[TrackerKey]string // key = {ClientId, SeqNumber}, val = PreviousValue
	mu      sync.Mutex
}

func (server *KVServer) Put(args *PutArgs, reply *PutReply) error {
	// TODO: Your code here.
	if server.id == server.view.Primary {
		DPrintf("Primary %v: Putting key: %v value: %v\n", server.id, args.Key, args.Value)
	} else {
		DPrintf("Backup %v: Putting key: %v value: %v\n", server.id, args.Key, args.Value)
	}

	// Backup rejects a direct client request!
	if args.IsClient && server.id != server.view.Primary {
		reply.Err = ErrWrongServer
		DPrintf("Wrong server\n")
		return nil
	} else if !args.IsClient && server.id == server.view.Primary {
		reply.Err = ErrNoKey
		DPrintf("Old Primary is detected\n")
		return nil
	}

	// Exclusive access to map & tracker
	server.mu.Lock()
	defer server.mu.Unlock()

	// Handles duplicates
	val, ok := server.tracker[args.TrackerKey]
	if ok {
		reply.PreviousValue = val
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
	}
	reply.Err = OK

	// Forward request to Backup
	args.IsClient = false
	replyBackup := &PutReply{}
	DPrintf("Connecting to Backup\n")
	for server.id == server.view.Primary &&
		server.view.Backup != "" &&
		!call(server.view.Backup, "KVServer.Put", args, replyBackup) &&
		replyBackup.Err != OK {

		time.Sleep(sysmonitor.PingInterval)
		DPrintf("Retrying to connect to Backup\n")
	}
	server.tracker[args.TrackerKey] = reply.PreviousValue

	if server.id == server.view.Primary {
		DPrintf("Primary %v: Map after update: %v\n", server.id, server.mp)
	} else {
		DPrintf("Backup %v: Map after update: %v\n", server.id, server.mp)
	}
	DPrintf("Ending Put in %v\n", server.id)

	return nil
}

func (server *KVServer) Get(args *GetArgs, reply *GetReply) error {
	// TODO: Your code here.

	if server.id == server.view.Primary {
		DPrintf("Primary %v: Getting key: %v\n", server.id, args.Key)
	} else {
		DPrintf("Backup %v: Getting key: %v\n", server.id, args.Key)
	}

	// Backup rejects a direct client request!
	if args.IsClient && server.id != server.view.Primary {
		reply.Err = ErrWrongServer
		DPrintf("Wrong server\n")
		return nil
	} else if !args.IsClient && server.id == server.view.Primary {
		reply.Err = ErrNoKey
		DPrintf("Old Primary is detected\n")
		return nil
	}

	// Exclusive access to map & tracker
	server.mu.Lock()
	defer server.mu.Unlock()

	// Handles duplicates
	val, ok := server.tracker[args.TrackerKey]
	if ok {
		reply.Value = val
		reply.Err = OK
		DPrintf("Duplicate request\n")
	} else {
		// Not duplicate - Normal Response
		val, ok := server.mp[args.Key]
		if !ok {
			val = ""
			reply.Err = ErrNoKey
		}
		server.tracker[args.TrackerKey] = val
		reply.Value = val
	}

	// Forward request to Backup
	args.IsClient = false
	replyBackup := &GetReply{}
	for server.id == server.view.Primary &&
		server.view.Backup != "" &&
		!call(server.view.Backup, "KVServer.Get", args, replyBackup) &&
		replyBackup.Err != OK {

		time.Sleep(sysmonitor.PingInterval)
		DPrintf("Retrying to connect to Backup\n")
	}

	DPrintf("Ending Get in %v with reply: %v\n", server.id, reply)
	return nil
}

// TODO
func (server *KVServer) Transfer(args *TransferArgs, reply *TransferReply) error {
	DPrintf("Starting Transfer in %v\n", server.id)

	if server.id == server.view.Primary {
		DPrintf("Rejecting transfer request from Old Primary\n")
		reply.Err = ErrNoKey
		return nil
	}

	// Exclusive access to map & tracker
	server.mu.Lock()
	defer server.mu.Unlock()

	// Update map & tracker
	server.mp = args.Mp
	server.tracker = args.Tracker

	DPrintf("Ending Transfer in %v\n", server.id)
	return nil
}

// ping the viewserver periodically.
func (server *KVServer) tick() {

	// This line will give an error initially as view and err are not used.
	view, err := server.monitorClnt.Ping(server.view.Viewnum)

	// TODO: Your code here.
	for err != nil {
		time.Sleep(sysmonitor.PingInterval)
		view, err = server.monitorClnt.Ping(server.view.Viewnum)
		DPrintf("Retrying to connect to sys monitor\n")
	}

	DPrintf("Starting tick in %v\n", server.id)
	DPrintf("Old view: %v\n", server.view)
	DPrintf("New view: %v\n", view)

	if view.Backup != "" && server.id == view.Primary && server.view.Backup != view.Backup {
		DPrintf("Transferring data to Backup\n")

		// Exclusive access to map & tracker
		server.mu.Lock()
		defer server.mu.Unlock()

		args := &TransferArgs{}
		args.Mp = server.mp
		args.Tracker = server.tracker
		TransferReply := &TransferReply{}
		for !call(view.Backup, "KVServer.Transfer", args, TransferReply) && TransferReply.Err != OK {
			time.Sleep(sysmonitor.PingInterval)
			DPrintf("Retrying to connect to Backup\n")
		}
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
	server.tracker = make(map[TrackerKey]string)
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
