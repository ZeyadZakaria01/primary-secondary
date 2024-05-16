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

// TODO
func (server *KVServer) ForwardPut(args *PutArgs, reply *PutReply) error {
	fmt.Println("Starting ForwardPut in ", server.id)
	fmt.Print("Putting key: ", args.Key, " value: ", args.Value)
	// Handles duplicates
	server.mu.Lock()
	defer server.mu.Unlock()
	tracker, ok := server.seq[args.Id]
	if ok && tracker.SeqNumber == args.Seq {
		print("Duplicate request\n")
		reply.PreviousValue = tracker.LastResp
	} else {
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
		tracker.SeqNumber = args.Seq
		tracker.LastResp = reply.PreviousValue
		server.seq[args.Id] = tracker
	}
	reply.Err = OK
	fmt.Println("map after update:")
	fmt.Println(server.mp)
	fmt.Println("Ending ForwardPut")
	return nil
}

func (server *KVServer) Put(args *PutArgs, reply *PutReply) error {
	fmt.Println("Starting Put in ", server.id)
	fmt.Println("Putting key: ", args.Key, " value: ", args.Value)
	// TODO: Your code here.
	// Backup rejects a direct client request!
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.id != server.view.Primary {
		fmt.Println("Wrong server")
		// server.view, _ = server.monitorClnt.Get() //FIXME
		reply.Err = ErrWrongServer
		return nil
	}
	// Handles duplicates
	tracker, ok := server.seq[args.Id]
	if ok && tracker.SeqNumber == args.Seq {
		reply.PreviousValue = tracker.LastResp
		fmt.Println("Duplicate request")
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
		tracker.SeqNumber = args.Seq
		tracker.LastResp = reply.PreviousValue
		server.seq[args.Id] = tracker
	}
	// ForwardPut request to Backup
	replyBackup := &PutReply{}
	fmt.Println("Connecting to Backup")
	for server.view.Backup != "" && !call(server.view.Backup, "KVServer.ForwardPut", args, replyBackup) && replyBackup.Err != OK {
		time.Sleep(sysmonitor.PingInterval)
		server.view, _ = server.monitorClnt.Get()
		fmt.Println("Retrying to connect to Backup")
	}
	fmt.Println("map after update:")
	fmt.Println(server.mp)
	fmt.Println("Ending Put")
	reply.Err = OK
	return nil
}

// TODO
func (server *KVServer) ForwardGet(args *GetArgs, reply *GetReply) error {
	fmt.Println("Starting ForwardGet in", server.id)
	fmt.Println("Getting args.Key: ", args.Key)

	server.mu.Lock()
	defer server.mu.Unlock()
	tracker, ok := server.seq[args.Id]
	if ok && tracker.SeqNumber == args.Seq {
		reply.Value = tracker.LastResp

		fmt.Println("Duplicate request")
	} else {
		value, ok := server.mp[args.Key]
		if !ok {
			value = ""
		}
		tracker.SeqNumber = args.Seq
		tracker.LastResp = value
		server.seq[args.Id] = tracker
		reply.Value = value
	}
	reply.Err = OK
	fmt.Println("reply.Value: ", reply.Value)
	fmt.Println("Ending ForwardGet")
	return nil
}

func (server *KVServer) Get(args *GetArgs, reply *GetReply) error {
	fmt.Println("Starting Get in ", server.id)
	fmt.Println("Getting args.Key: ", args.Key)
	// TODO: Your code here.
	server.view, _ = server.monitorClnt.Get()
	if server.id != server.view.Primary {
		server.view, _ = server.monitorClnt.Get()
		reply.Err = ErrWrongServer
		fmt.Println("Wrong server")
		return nil
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	tracker, ok := server.seq[args.Id]
	if ok && tracker.SeqNumber == args.Seq {
		reply.Value = tracker.LastResp
		reply.Err = OK
		fmt.Println("Duplicate request")
		return nil
	}
	reply.Err = OK
	value, ok := server.mp[args.Key]
	if !ok {
		value = ""
		reply.Err = ErrNoKey
	}
	tracker.SeqNumber = args.Seq
	tracker.LastResp = value
	server.seq[args.Id] = tracker
	fmt.Println("Connecting to Backup")
	// ForwardGet request to Backup
	replyBackup := &GetReply{}
	for server.view.Backup != "" && !call(server.view.Backup, "KVServer.ForwardGet", args, replyBackup) && replyBackup.Err != OK {
		server.view, _ = server.monitorClnt.Get()
		time.Sleep(sysmonitor.PingInterval)
		server.view, _ = server.monitorClnt.Get()
		fmt.Println("Retrying to connect to Backup")
	}
	reply.Value = value
	fmt.Println("reply.Value: ", reply.Value)
	fmt.Println("Ending Get")

	return nil
}

// TODO
func (server *KVServer) Transfer(args *TransferArgs, reply *TransferReply) error {
	view, _ := server.monitorClnt.Get()
	server.view = view
	fmt.Println("Starting Transfer")
	server.mu.Lock()
	defer server.mu.Unlock()
	server.mp = args.Mp
	server.seq = args.Seq
	fmt.Println("Finished Transfer")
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
	fmt.Println("Starting tick")
	fmt.Println("old view: ", server.view)
	fmt.Println("new view: ", view)
	fmt.Println("server id: ", server.id)
	if view.Viewnum != server.view.Viewnum && server.id == view.Primary && view.Backup != "" {
		fmt.Println("Transferring data to Backup")
		args := &TransferArgs{}
		args.Mp = server.mp
		args.Seq = server.seq
		call(view.Backup, "KVServer.Transfer", args, nil)
	}
	server.view = view
	fmt.Println("Ending tick")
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
