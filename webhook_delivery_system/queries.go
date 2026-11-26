package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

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
		notify <- 1
	}

}

// checks for all deliveries that need to be delivered
func (pgxdb *Postgres) PollData(ctx context.Context, deliveryids []string) ([]*delivery, error) {
	type eventwithtime struct {
		event
		eventbornat time.Time
	}
	var allevents []eventwithtime

	eventmap := make(map[string]eventwithtime)
	deliverymap := make(map[string]*delivery)
	var newids []string
	tx, err := pgxdb.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	query0 := "SELECT id,merchantid,resourceid,message,eventbornat FROM event WHERE handled=false"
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
		allevents = append(allevents, newevent)
	}

	for _, event := range allevents {
		eventmap[event.id] = event

		query1 := "SELECT endpointid FROM subscriptions WHERE merchantid=$1 and eventtype=$2"
		rows1, err := pgxdb.pool.Query(ctx, query1, event.merchantID, event.message)
		if err != nil {
			return nil, err
		}

		for rows1.Next() {
			var oneid string
			if err := rows1.Scan(&oneid); err != nil {
				return nil, err
			} else {
				query2 := "INSERT INTO delivery(eventid,endpointid,resourceid) VALUES($1,$2,$3)"
				if _, err := tx.Exec(ctx, query2, event.id, oneid, event.resourceID); err != nil {
					return nil, err
				} else {
					newids = append(newids, oneid)
				}

			}
		}
		rows1.Close()

	}
	query3 := "UPDATE event set handled=true WHERE id=ANY($1)"
	if _, err := tx.Exec(ctx, query3, newids); err != nil {
		return nil, err
	}
	if txerr := tx.Commit(ctx); txerr != nil {
		return nil, txerr
	}

	var deliveries []*delivery
	query4 := "SELECT id,eventid,endpointid,resourceid,retryat,attemptcount FROM delivery WHERE state='queued' and NOT (id = ANY($1))"

	rows4, err := pgxdb.pool.Query(ctx, query4, deliveryids)
	if err != nil {
		return nil, err
	}
	defer rows4.Close()
	for rows4.Next() {
		var newdelivery delivery
		if err := rows4.Scan(&newdelivery.id, &newdelivery.eventid, &newdelivery.endpointid, &newdelivery.resourceID, &newdelivery.retryAt); err != nil {
			return nil, err
		}
		newdelivery.eventbornat = eventmap[newdelivery.eventid].eventbornat
		newdelivery.message = eventmap[newdelivery.id].message
		newdelivery.trydone.Store(false)

		deliverymap[newdelivery.id] = &newdelivery
	}
	if err := rows4.Err(); err != nil {
		return nil, err
	}
	query5 := "SELECT id,deliveryid,attempttime,error,statuscode,durationms FROM atttempt WHERE deliveryid in ($1) and NOT (id = ANY($2))"
	var includelist []string
	for _, delivery := range deliverymap {
		includelist = append(includelist, delivery.id)
	}
	rows5, err := pgxdb.pool.Query(ctx, query5, includelist, deliveryids)
	if err != nil {
		return nil, err
	}
	defer rows5.Close()
	for rows5.Next() {
		var newattempt attempt
		var deliveryid string
		rows5.Scan(nil, &deliveryid, newattempt.timestamp, newattempt.err, newattempt.status, newattempt.duration)
		deliverymap[deliveryid].attempts = append(deliverymap[deliveryid].attempts, newattempt)
	}
	for _, delivery := range deliverymap {
		deliveries = append(deliveries, delivery)
	}
	return deliveries, nil
}
func (pgxdb *Postgres) GetEndpoints(ctx context.Context) (map[string]*endpoint, error) {

	deliverymap := make(map[string]*endpoint)

	var endpoints []*endpoint

	query := "SELECT  DISTINCT id,urlstring,lanecount,consecfailures,learnedrate,registeredrate,active,failmessage FROM endpoint WHERE active=true"
	rows, err := pgxdb.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var endpoint endpoint
		var consecfailures int
		var registeredrate int
		var learnedrate int
		var lanecount int
		err := rows.Scan(&endpoint.id, &endpoint.url, &lanecount, &consecfailures, &learnedrate, &registeredrate)
		if err != nil {
			return nil, err
		}
		endpoint.consecfailures.Store(int32(consecfailures))
		endpoint.lanecount.Store(int32(lanecount))
		if learnedrate != 0 {
			endpoint.ratelimit.Store(int32(learnedrate))
		}
		endpoint.registeredrate.Store(int32(registeredrate))

		endpoints = append(endpoints, &endpoint)

	}
	for _, endpoint := range endpoints {
		deliverymap[endpoint.id] = endpoint

	}
	return deliverymap, nil

}
func (pgxdb *Postgres) Getdeliveries(ctx context.Context, endpoints map[string]*endpoint) {
	check := time.NewTicker(60 * time.Second)
	for {

		var pollerr error
		var deliveries []*delivery
		var activedeliveries []string //to be retrieved
		select {
		case <-notify:

		case <-check.C:

		}
		deliveries, pollerr = pgxdb.PollData(ctx, activedeliveries)
		if pollerr != nil {
			//handle errors
		}

		for _, delivery := range deliveries {
			ep, ok := endpoints[delivery.endpointid]
			if ok == false {
				//handle errors

			}
			ep.queue <- delivery
		}
	}
	check.Stop()
}
func (pgxdb *Postgres) NewEndpoint(endpoint *endpoint)                 {}
func (pgxdb *Postgres) NewDelivery(delivery *delivery)                 {}
func (pgxdb *Postgres) NewAttempt(attempt)                             {}
func (pgxdb *Postgres) NewSubscription(event event, endpointid string) {}

func (pgxdb *Postgres) Updatedelivery(delivery *delivery) {

}
func (pgxdb *Postgres) UpdateResource(event event) {}

func (pgxdb *Postgres) UpdateEndpoint(endpoint *endpoint) {}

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
