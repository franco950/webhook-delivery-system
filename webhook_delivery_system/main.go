package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/joho/godotenv"
)

func register(url string) *endpoint {

	// id := uuid.New()
	newid := ""
	lanemap := make(map[int]chan *delivery)
	laneresources := make(map[int]chan *delivery)

	x := &endpoint{
		id:             newid,
		lanemap:        lanemap,
		queue:          make(chan *delivery, configs.endpointcap),
		url:            url,
		parked:         []*delivery{},
		lanecount:      atomic.Int32{},
		consecfailures: atomic.Int32{},
		ratelimit:      atomic.Int32{},
		tokenchan:      make(chan int32, configs.tokencap),
		tokencount:     atomic.Int32{},
		giventokens:    atomic.Int32{},
		laneresources:  laneresources,
		resizecalled:   atomic.Bool{},
	}
	x.ratelimit.Store(int32(configs.initratelimit))
	x.resourcemap = make(map[string][]*delivery)
	x.lanecount.Store(configs.lanecount)

	for range configs.tokencount {
		x.tokenchan <- 1
	}

	x.resizewake = make(chan int)

	x.resizeack = make(chan int)
	x.tokencount.Store(int32(configs.tokencount))
	x.giventokens.Store(int32(configs.tokencount))

	return x

}

func drainhold() {
	for flusher.Load() > 0 {
		time.Sleep(5 * time.Second)
	}
	for _, v := range endpoints {

		for len(v.queue) > 0 {
			time.Sleep(5 * time.Second)

		}

		lane := v.lanemap
		for _, v := range lane {
			if len(v) > 0 {
				time.Sleep(5 * time.Second)
				drainhold()
			}

		}

		v.mu.Lock()
		maplen := len(v.resourcemap)
		v.mu.Unlock()
		for maplen > 0 {

			time.Sleep(5 * time.Second)
			v.mu.Lock()
			maplen = len(v.resourcemap)
			v.mu.Unlock()

		}

		resources := v.laneresources

		for _, v := range resources {
			if len(v) > 0 {
				time.Sleep(5 * time.Second)
				drainhold()
			}

		}
		for v.holding.Load() > 0 {
			time.Sleep(5 * time.Second)
		}

	}

}
func logdrain() {

	for range 5 {
		<-logsdone

	}

}

var pgxdb *Postgres
var restartflag = []bool{}

func main() {
	go http.ListenAndServe("localhost:6060", nil)

	custom.MaxIdleConnsPerHost = 2000
	custom.MaxIdleConns = 2000
	custom.MaxConnsPerHost = 2000
	custom.IdleConnTimeout = 10 * time.Second

	//endpointcount := 0
	if err := godotenv.Load("../.env"); err != nil {
		log.Println("no ../.env loaded:", err)
	}
	pgxdb = MyPostgresSetup()
	newmap, err := pgxdb.GetEndpoints(context.Background())
	endpointmap = newmap
	if err != nil {
		log.Fatal(err)
	}

	// for range Numendpoints {
	// 	url := strconv.Itoa(endpointcount)
	// 	var endpoint1 = register("http://127.0.0.1:8080/" + url)
	// 	endpoints = append(endpoints, endpoint1)
	// 	endpointcount += 1
	// }

	done := make(chan struct{})

	waiter := &sync.WaitGroup{}

	go Generate(context.Background())
	go pgxdb.Listener(context.Background())
	for range configs.numpollers {
		restartflag = append(restartflag, true)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go pgxdb.Getdeliveries(ctx)
	go allflush(endpointmap)
	go batchdeliveries()

	go performancetracker(metrics)
	go gomanager(gologs, done, waiter)
	go endpointlogger(endpointlogs, done, waiter)
	go ReceiveEvents(EventChannel, done)
	go refusaltracker(responsechan)
	go poller(pollchan)
	for _, endpoint := range endpoints {

		go endpoint.lanework()
		go endpoint.retrywork()

	}

	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	fmt.Println("quit signal received, waiting for queues to drain")
	close(draincalled)
	drainhold()
	close(done)
	waiter.Wait()
	close(updatechan)
	close(responsechan)
	close(metrics)
	close(gologs)
	close(endpointlogs)
	cancel()
	<-deliverydone
	<-batchdone
	close(pollchan)
	logdrain()

}
