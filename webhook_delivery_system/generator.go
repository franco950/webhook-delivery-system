package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

type sender struct {
	at    int
	event event
}

var holdingchannel = make(chan sender, 1800001)
var EventChannel = make(chan event)

// //Merchant group	Share of events
// Backend merchants 	70%
// ERP merchants 	5%
// Shared-hosting merchants 	10%
// Merchants with no endpoint 	15%

// mapping event id to endpoint ids
var Subscriptions = map[string][]string{}

func readevents() {
	//events_15000_200ps.csv
	//events_300000_3000ps.csv
	//events_1800000_3000ps.csv
	//events_900000_1500ps.csv
	//events_1350000_2250ps.csv
	file, filerror := os.Open("../tracegen/traces/A600_B40_C1_D1_E300_F200_N3000/events_1350000_2250ps.csv")
	if filerror != nil {
		panic(filerror)
	}
	defer file.Close()
	reader := csv.NewReader(file)
	count := 0
	for {

		row, err := reader.Read()
		if count == 0 {
			count += 1
			continue
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}

		newevent := event{row[2], row[3], row[4], row[5], make(chan []endresponse, 1)}
		list := strings.Split(row[6], "|")
		for i, v := range list {
			value, err := strconv.Atoi(v)
			if err != nil {
				panic(err)
			}
			list[i] = endpoints[value].id
		}
		Subscriptions[newevent.id] = list
		i, err := strconv.Atoi(row[1])
		if err != nil {
			panic(err)
		}
		newsender := sender{i, newevent}
		holdingchannel <- newsender
	}

}

var ingestticker = time.NewTicker(20 * time.Millisecond)

func Generate(ctx context.Context) {
	ingest := pgx.Batch{}

	readevents()
	start := time.Now()

	for range len(holdingchannel) {

		one := <-holdingchannel

		when := start.Add(time.Duration(one.at * int(time.Millisecond)))
		now := time.Now()
		var ingesterr error
		if when.Before(now) {

			ingesterr = pgxdb.IngestData(ctx, ingestticker.C, &ingest, time.Now(), one.event)

			//EventChannel <- one.event
		} else {
			time.Sleep(time.Until(when))
			ingesterr = pgxdb.IngestData(ctx, ingestticker.C, &ingest, time.Now(), one.event)

		}
		if ingesterr != nil {

			newlog := responselog{time.Now(), one.event.id, one.event.merchantID, ingesterr.Error()}
			responsechan <- newlog

		} else {
			newlog := responselog{time.Now(), one.event.id, one.event.merchantID, "success or no flush"}
			responsechan <- newlog
		}

	}
	err := flushbatch(context.Background(), &ingest)
	if err != nil {
		fmt.Println(err)
	}

	quit <- syscall.SIGINT

}
