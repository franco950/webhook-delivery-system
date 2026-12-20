create index event_handle_index on event(seq) where handled=false;
create index delivery_state_index on delivery(eventid) where state='queued';
