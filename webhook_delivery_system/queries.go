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
func (pgxdb *Postgres) IngestData(ctx context.Context, eventbornat time.Time, event event) error {
	tx, err := pgxdb.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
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
	if _, err := tx.Exec(ctx, query1, event.resourceID, event.merchantID, resourcetype, resourcestate); err != nil {
		return err
	}
	query2 := "INSERT INTO event(id,eventtype,merchantid,resourceid,message,eventbornat) VALUES($1,$2,$3,$4,$5,$6);"
	if _, err := tx.Exec(ctx, query2, event.id, event.message, event.merchantID, event.resourceID, newmessage, eventbornat); err != nil {
		return err
	}
	query3 := "SELECT pg_notify('new_events', '')"
	if _, err := tx.Exec(ctx, query3); err != nil {
		return err
	}

	return tx.Commit(ctx)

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
	type eventwithtime struct {
		event
		eventbornat time.Time
	}
	var allevents []eventwithtime

	eventmap := make(map[string]eventwithtime)
	deliverymap := make(map[string]*delivery)

	eventids := []string{}
	tx, err := pgxdb.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	query0 := "SELECT id,merchantid,resourceid,eventtype,eventbornat FROM event WHERE handled=false ORDER BY seq"
	rows0, err := pgxdb.pool.Query(ctx, query0)
	if err != nil {
		return nil, err
	}
	defer rows0.Close()

	for rows0.Next() {
		var newevent eventwithtime
		if err := rows0.Scan(&newevent.id, &newevent.merchantID, &newevent.resourceID, &newevent.message, &newevent.eventbornat); err != nil {
			return nil, err
		}
		eventids = append(eventids, newevent.id)
		allevents = append(allevents, newevent)
	}
	if err := rows0.Err(); err != nil {
		return nil, err
	}
	for _, event := range allevents {
		eventmap[event.id] = event

		query2 := "INSERT INTO delivery(eventid,endpointid,resourceid) SELECT $1,endpointid,$2 FROM subscriptions WHERE merchantid=$3 and eventtype=$4"
		if _, err := tx.Exec(ctx, query2, event.id, event.resourceID, event.merchantID, event.message); err != nil {
			return nil, err
		}

	}
	query3 := "UPDATE event set handled=true WHERE id=ANY($1)"
	if _, err := tx.Exec(ctx, query3, eventids); err != nil {
		return nil, err
	}
	if txerr := tx.Commit(ctx); txerr != nil {
		return nil, txerr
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
	newpoll.numevents = len(allevents)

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
	defer check.Stop()
	var newactive []string
	for {

		var pollerr error
		var deliveries []*delivery

		select {
		case <-notify:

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

				} else {
					ep.queue <- delivery
				}

			}

		}
	}

}
func (pgxdb *Postgres) NewEndpoint(endpoint *endpoint) {}
func (pgxdb *Postgres) NewDelivery(delivery *delivery) {}

func (pgxdb *Postgres) NewSubscription(event event, endpointid string) {}

func (pgxdb *Postgres) Updatedelivery(state string, attempt attempt, delivery *delivery, attemptcount int) {
	tx, err := pgxdb.pool.Begin(context.Background())

	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	var retryat time.Time
	var query string
	if state == delstatus.retry_wait {
		retryat = delivery.retryAt
		query := "UPDATE delivery SET state=$1,attemptcount=$2,retryat=$3 where id=$4"
		_, err = tx.Exec(context.Background(), query, state, attemptcount, retryat, delivery.id)
	} else {
		query := "UPDATE delivery SET state=$1,attemptcount=$2 where id=$3"
		_, err = tx.Exec(context.Background(), query, state, attemptcount, delivery.id)
	}
	if err != nil {
		log.Fatal(err)
	}

	var e *string
	if attempt.err != nil {
		str := attempt.err.Error()
		e = &str
	}
	query = "INSERT INTO attempt(deliveryid,attempttime,error,statuscode,durationms) values ($1, $2, $3, $4, $5)"
	_, err = tx.Exec(context.Background(), query, delivery.id, attempt.timestamp, &e, attempt.status, attempt.duration.Milliseconds())
	if err != nil {
		log.Fatal(err)
	}

	err = tx.Commit(context.Background())
	if err != nil {
		log.Fatal(err)
	}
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
