ALTER TABLE delivery ALTER COLUMN id SET DEFAULT gen_random_uuid();
ALTER TABLE attempt ALTER COLUMN id SET DEFAULT gen_random_uuid();


