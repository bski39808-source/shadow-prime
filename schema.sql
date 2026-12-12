-- Run once in the Supabase SQL editor. Uses its own table, so your existing "messages" table is untouched.
create table if not exists public.shadow_messages (
  id   uuid primary key,
  room text   not null,
  name text   not null,
  text text   not null,
  t    bigint not null,
  exp  bigint not null default 0
);
create index if not exists shadow_messages_room_t on public.shadow_messages (room, t desc);
-- The server uses the service key, so lock the table from the public API:
alter table public.shadow_messages enable row level security;

-- Reports from users (needed for chat apps that allow user-written content)
create table if not exists public.shadow_reports (
  id       uuid primary key,
  room     text   not null,
  reporter text   not null,
  author   text   not null,
  msg_id   text,
  text     text,
  t        bigint not null
);
alter table public.shadow_reports enable row level security;

-- People (step 1: accounts and friend codes)
create table if not exists public.shadow_users (
  id        text primary key,
  kind      text   not null,
  name      text   not null,
  avatar    text,
  code      text   not null unique,
  created   bigint not null,
  last_seen bigint not null,
  secret    text
);
alter table public.shadow_users enable row level security;
