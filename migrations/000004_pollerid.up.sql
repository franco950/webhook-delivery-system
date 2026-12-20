ALTER TABLE event ADD COLUMN pollerid integer NOT NULL;
create index poll_handle_index on event(pollerid,seq) where handled=false;


