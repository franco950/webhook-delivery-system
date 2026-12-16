package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Postgres struct {
	pool *pgxpool.Pool
}

// stored data from the channel to db

func (pgxdb *Postgres) IngestData(ctx context.Context, tic <-chan time.Time, ingest *pgx.Batch, eventbornat time.Time, event event) error {
	var newmessage any
	if message, err := json.Marshal(event.message); err != nil {
		return err
	} else {
		newmessage = message
	}
	resource := strings.Split(event.message, ".")
	resourcetype := resource[0]
	resourcestate := resource[1]
	query1 := "INSERT INTO resource(id,merchantid,resourcetype,resourcestate) VALUES($1,$2,$3,$4) ON CONFLICT(id) DO UPDATE SET resourcestate=$4"
	ingest.Queue(query1, event.resourceID, event.merchantID, resourcetype, resourcestate)

	query2 := "INSERT INTO event(id,eventtype,merchantid,resourceid,message,eventbornat) VALUES($1,$2,$3,$4,$5,$6);"
	ingest.Queue(query2, event.id, event.message, event.merchantID, event.resourceID, newmessage, eventbornat)

	select {
	case <-tic:
		err := flushbatch(context.Background(), ingest)
		if err != nil {
			log.Fatal(err)
		}

	default:
	}

	return nil

}
func flushbatch(ctx context.Context, ingest *pgx.Batch) error {
	query3 := "SELECT pg_notify('new_events', '')"
	ingest.Queue(query3)
	send := pgxdb.pool.SendBatch(ctx, ingest)

	if err := send.Close(); err != nil {
		return err
	}
	*ingest = pgx.Batch{}
	return nil
}

var notify = make(chan int, 1)

func (pgxdb *Postgres) Listener(ctx context.Context) error {
	conn, err := pgxdb.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	_, conerr := conn.Exec(ctx, "LISTEN new_events")
	if conerr != nil {
		return conerr
	}
	for {
		_, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			return err
		}
		select {
		case notify <- 1:
		default:
		}

	}

}

// checks for all deliveries that need to be delivered
type poll struct {
	start         time.Time
	time          time.Duration
	numevents     int
	numdeliveries int
}

var pollchan = make(chan poll, 10000)

func (pgxdb *Postgres) PollData(ctx context.Context) ([]*delivery, error) {
	newpoll := poll{}
	pollstart := time.Now()
	newpoll.start = pollstart

	deliverymap := make(map[string]*delivery)

	query0 := "WITH eventrows as (UPDATE event SET handled=true WHERE id in (SELECT * FROM event WHERE handled=false LIMIT 1000 ) RETURNING *) INSERT INTO delivery(eventid,endpointid,resourceid) SELECT eventrows.id,subscriptions.endpointid,eventrows.resourceid FROM subscriptions join eventrows ON subscriptions.merchantid=eventrows.merchantid AND subscriptions.eventtype=eventrows.eventtype RETURNING delivery.eventid"
	rows, err := pgxdb.pool.Query(ctx, query0)
	if err != nil {
		return nil, err
	}
	var eventids = make(map[string]string)
	defer rows.Close()
	for rows.Next() {
		var id string
		err := rows.Scan(&id)
		if err != nil {
			return nil, err
		}
		eventids[id] = id
	}

	if err = rows.Err(); err != nil {
		return nil, err
	}
	var deliveries []*delivery
	allowedstates := []string{delstatus.queued, delstatus.delivering, delstatus.retry_wait}

	query4a := " WITH claimed as (UPDATE delivery set state='delivering' FROM  event WHERE delivery.eventid=event.id AND state ='queued'  RETURNING delivery.id,delivery.eventid,delivery.endpointid,delivery.resourceid,event.eventbornat,event.eventtype,delivery.state,event.seq) SELECT id,eventid,endpointid,resourceid,eventbornat,eventtype,state FROM claimed ORDER BY seq"
	query4b := "SELECT delivery.id,delivery.eventid,delivery.endpointid,delivery.resourceid,event.eventbornat,event.eventtype,delivery.state  FROM delivery join event on delivery.eventid=event.id WHERE state = ANY($1) ORDER BY event.seq"
	var query4 string
	var args []string
	var rows4 pgx.Rows
	if restartflag == true {
		query4 = query4b
		args = allowedstates
		rows4, err = pgxdb.pool.Query(ctx, query4, args)

	} else {
		query4 = query4a
		rows4, err = pgxdb.pool.Query(ctx, query4)

	}

	if err != nil {
		return nil, err
	}
	defer rows4.Close()

	var deliverystate string
	var delcount = make(map[*delivery]string)
	for rows4.Next() {
		var newdelivery delivery

		if err := rows4.Scan(&newdelivery.id, &newdelivery.eventid, &newdelivery.endpointid, &newdelivery.resourceID, &newdelivery.eventbornat, &newdelivery.message, &deliverystate); err != nil {
			return nil, err
		}

		newdelivery.trydone.Store(false)
		deliveries = append(deliveries, &newdelivery)

		delcount[&newdelivery] = deliverystate

		deliverymap[newdelivery.id] = &newdelivery
	}
	if err := rows4.Err(); err != nil {
		return nil, err
	}

	query5 := "SELECT deliveryid,attempttime,error,statuscode,durationms FROM attempt WHERE deliveryid = ANY($1);"

	includelist := []string{}
	attemptlist := []string{}
	for _, delivery := range deliveries {
		includelist = append(includelist, delivery.id)
		if delcount[delivery] != delstatus.queued && restartflag == true {
			attemptlist = append(attemptlist, delivery.id)

		}
	}

	if len(attemptlist) > 0 {
		rows5, err := pgxdb.pool.Query(ctx, query5, attemptlist)
		if err != nil {
			return nil, err
		}
		defer rows5.Close()
		for rows5.Next() {

			var status *int32
			var duration *time.Duration
			var timestamp *time.Time
			var attempterr *string

			var deliveryid string

			err := rows5.Scan(&deliveryid, &timestamp, &attempterr, &status, &duration)
			if err != nil {
				return nil, err
			}
			var newerr error
			if attempterr != nil {
				newerr = errors.New(*attempterr)
			}
			var newstatus int
			if status != nil {
				newstatus = int(*status)
			}
			var newduration time.Duration
			if duration != nil {
				newduration = *duration
				newduration *= time.Millisecond
			}
			newattempt := attempt{timestamp: *timestamp, err: newerr, status: newstatus, duration: newduration}

			deliverymap[deliveryid].attempts = append(deliverymap[deliveryid].attempts, newattempt)

		}
		if err := rows5.Err(); err != nil {
			return nil, err
		}
	}
	if len(includelist) > 0 && restartflag == true {
		query6 := "UPDATE delivery set state='delivering' WHERE id = ANY($1);"
		_, err = pgxdb.pool.Exec(ctx, query6, includelist)
		if err != nil {
			return nil, err
		}
	}

	restartflag = false
	newpoll.numdeliveries = len(deliveries)
	newpoll.numevents = len(eventids)

	pollend := time.Since(pollstart)
	newpoll.time = pollend
	pollchan <- newpoll
	return deliveries, nil
}

func (pgxdb *Postgres) GetEndpoints(ctx context.Context) (map[string]*endpoint, error) {

	query := "SELECT   id,urlstring,lanecount,consecfailures,learnedrate,registeredrate FROM endpoint WHERE active=true ORDER BY id::int"
	rows, err := pgxdb.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		url := ""
		var endpoint *endpoint = register(url)
		var consecfailures int
		var registeredrate *int32
		var learnedrate *int32
		var lanecount int
		err := rows.Scan(&endpoint.id, &endpoint.url, &lanecount, &consecfailures, &learnedrate, &registeredrate)
		if err != nil {
			return nil, err
		}

		endpoint.consecfailures.Store(int32(consecfailures))

		if lanecount != 0 {
			endpoint.lanecount.Store(int32(lanecount))
		}
		if learnedrate != nil {

			endpoint.ratelimit.Store(*learnedrate)
		}
		if registeredrate != nil {
			endpoint.registeredrate.Store(*registeredrate)
		}
		for y := range endpoint.lanecount.Load() {
			endpoint.lanemap[int(y)] = make(chan *delivery, configs.endpointcap)
			endpoint.laneresources[int(y)] = make(chan *delivery, configs.retrychansize)

		}
		endpointmap[endpoint.id] = endpoint
		endpoints = append(endpoints, endpoint)

	}

	return endpointmap, nil

}

var deliverydone = make(chan struct{})

func (pgxdb *Postgres) Getdeliveries(ctx context.Context, endpoints map[string]*endpoint) {

	check := time.NewTicker(60 * time.Second)
	flush := time.NewTicker(100 * time.Millisecond)
	defer check.Stop()
	var newactive []string
	for {

		var pollerr error
		var deliveries []*delivery

		select {
		case <-notify:
		case <-flush.C:
			for _, ep := range endpoints {

				if len(ep.deliverybank) > 0 {
					ep.bankflush()

				}

			}
			continue

		case <-check.C:

		case done := <-ctx.Done():

			deliverydone <- done
			return

		}
		deliveries, pollerr = pgxdb.PollData(context.Background())
		if pollerr != nil {
			log.Fatal(pollerr)
		} else {

			for _, delivery := range deliveries {
				newactive = append(newactive, delivery.id)
				ep, ok := endpoints[delivery.endpointid]
				if ok == false {
					log.Fatal("error getting a deivery inside getdeliveries")

				} else if len(ep.queue) < configs.endpointcap {
					if len(ep.deliverybank) == 0 {
						ep.queue <- delivery
					} else {
						ep.deliverybank = append(ep.deliverybank, delivery)
						flusher.Add(1)
						ep.bankflush()

					}

				} else {
					ep.deliverybank = append(ep.deliverybank, delivery)
					flusher.Add(1)

				}

			}

		}
	}

}
func (pgxdb *Postgres) NewEndpoint(endpoint *endpoint) {}
func (pgxdb *Postgres) NewDelivery(delivery *delivery) {}

func (pgxdb *Postgres) NewSubscription(event event, endpointid string) {}

var deliverybatch = &pgx.Batch{}
var deliverytic = time.NewTicker(100 * time.Millisecond)

type updatevars struct {
	state        string
	attempt      attempt
	delivery     *delivery
	attemptcount int
}

var updatechan = make(chan updatevars, 5000)
var batchdone = make(chan struct{})

func batchdeliveries() {
	for {
		select {
		case vars, ok := <-updatechan:
			if ok == false {
				sendbatch()
				batchdone <- struct{}{}
				return

			} else {
				pgxdb.Updatedelivery(vars.state, vars.attempt, vars.delivery, vars.attemptcount)

			}

		case <-deliverytic.C:
			if deliverybatch.Len() > 0 {
				sendbatch()
				*deliverybatch = pgx.Batch{}
			}

		}
	}

}
func sendbatch() {
	send := pgxdb.pool.SendBatch(context.Background(), deliverybatch)
	if err := send.Close(); err != nil {
		log.Fatal(err)
	}
}

func (pgxdb *Postgres) Updatedelivery(state string, attempt attempt, delivery *delivery, attemptcount int) {

	var retryat time.Time
	var query string
	if state == delstatus.retry_wait {
		retryat = delivery.retryAt
		query := "UPDATE delivery SET state=$1,attemptcount=$2,retryat=$3 where id=$4"
		deliverybatch.Queue(query, state, attemptcount, retryat, delivery.id)

	} else {
		query := "UPDATE delivery SET state=$1,attemptcount=$2 where id=$3"
		deliverybatch.Queue(query, state, attemptcount, delivery.id)
	}

	var e *string
	if attempt.err != nil {
		str := attempt.err.Error()
		e = &str
	}
	query = "INSERT INTO attempt(deliveryid,attempttime,error,statuscode,durationms) values ($1, $2, $3, $4, $5)"
	deliverybatch.Queue(query, delivery.id, attempt.timestamp, &e, attempt.status, attempt.duration.Milliseconds())

}
func (pgxdb *Postgres) UpdateResource(event event) {}

func (pgxdb *Postgres) UpdateEndpoint(endpoint *endpoint) {
	query := "UPDATE endpoint SET lanecount=$1,learnedrate=$2 WHERE id=$3"
	lanecount := endpoint.lanecount.Load()
	ratelimit := endpoint.ratelimit.Load()
	_, err := pgxdb.pool.Exec(context.Background(), query, lanecount, ratelimit, endpoint.id)
	if err != nil {
		log.Fatal(err)
	}
}

func MyPostgresSetup() *Postgres {
	url := os.Getenv("DATABASE_URL")
	if len(url) == 0 {
		log.Fatal("empty db url")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		log.Fatal(err)
	}
	cfg.MaxConns = 20
	cfg.MinConns = 2
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		log.Fatal(err)
	}
	pgxdb := &Postgres{pool}
	tmctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pingerr := pgxdb.pool.Ping(tmctx)
	if pingerr != nil {
		log.Fatal(pingerr)
	}
	fmt.Println("connected to Postgres database!")
	return pgxdb
}
