-- One Postgres server, one database per service (no cross-service SQL joins).
CREATE DATABASE catalog;
CREATE DATABASE inventory;
CREATE DATABASE checkout;
CREATE DATABASE notifications;
CREATE DATABASE psp;
