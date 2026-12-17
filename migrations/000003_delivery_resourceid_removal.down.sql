ALTER TABLE delivery ADD CONSTRAINT delivery_resourceid_fkey
    FOREIGN KEY (resourceid) REFERENCES resource(id);