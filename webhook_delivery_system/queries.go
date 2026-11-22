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
	var message any
	if message, err = json.Marshal(event.message); err != nil {
		return err
	}
	resource := strings.Split(event.message, ".")
	resourcetype := resource[0]
	resourcestate := resource[1]
	query1 := "INSERT INTO resource(id,merchantid,resourcetype,resourcestate) VALUES($1,$2,$3,$4) ON CONFLICT(id) DO UPDATE SET resourcestate=$4"

	if _, err := tx.Exec(ctx, query1, event.resourceID, event.merchantID, resourcetype, resourcestate); err != nil {
		return err
	}
	query2 := "INSERT INTO event(id,eventtype,merchantid,resourceid,message,eventbornat) VALUES($1,$2,$3,$4,$5,$6)"

	if _, err := tx.Exec(ctx, query2, event.id, event.message, event.merchantID, event.resourceID, message, eventbornat); err != nil {
		return err
	}

	return tx.Commit(ctx)

}

// checks for all deliveries that need to be delivered
func (pgxdb *Postgres) PollData(event event, ctx context.Context) ([]delivery, error) {
	tx, err := pgxdb.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	query2 := "INSERT INTO delivery(eventid,endpointid,resourceid,eventbornat) VALUES($1,(SELECT endpointid FROM subscriptions WHERE merchantid=$4 and eventtype=$5),$2,$3)"

	if _, err := tx.Exec(ctx, query2, event.id, event.resourceID, event.eventbornat, event.merchantID, event.message); err != nil {
		return nil, err
	}
	var deliveries []delivery
	query := "SELECT id,eventid,endpointid,resourceid,state,retryat,attemptcount FROM delivery WHERE state='queued'"
	rows, err := pgxdb.pool.Query(ctx, query, false)
	if err != nil {
		panic(err)
	}
	defer rows.Close()
	for rows.Next() {
		var newdelivery delivery
		if err := rows.Scan(&newdelivery.id, &newdelivery.eventid, &newdelivery.resourceID, &newdelivery.retryAt); err != nil {
			panic(err)
		}
	}
	if err := rows.Err(); err != nil {
		panic(err)
	}
	return deliveries, nil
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
