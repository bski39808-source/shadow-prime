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

-- Profile setup (age, location, photo, bio). Run once if you already created shadow_users:
alter table public.shadow_users
  add column if not exists pid text,
  add column if not exists birth_year int,
  add column if not exists location text,
  add column if not exists show_location boolean default false,
  add column if not exists bio text,
  add column if not exists photo text,
  add column if not exists photo_v bigint,
  add column if not exists onboarded boolean default false;
create index if not exists shadow_users_pid on public.shadow_users (pid);

-- Step 2: friends and one-to-one chats
create table if not exists public.shadow_friends (
  pair    text primary key,
  a       text   not null,
  b       text   not null,
  status  text   not null,
  created bigint not null
);
create table if not exists public.shadow_dms (
  id     uuid primary key,
  pair   text   not null,
  sender text   not null,
  text   text   not null,
  t      bigint not null,
  exp    bigint not null default 0
);
create index if not exists shadow_dms_pair_t on public.shadow_dms (pair, t desc);
create table if not exists public.shadow_blocks (
  id      text primary key,
  blocker text not null,
  blocked text not null
);
alter table public.shadow_friends enable row level security;
alter table public.shadow_dms enable row level security;
alter table public.shadow_blocks enable row level security;

-- Update: polls, photos and stickers
alter table public.shadow_messages add column if not exists kind text, add column if not exists data text;
alter table public.shadow_dms add column if not exists kind text, add column if not exists data text;
create table if not exists public.shadow_media (
  id   text primary key,
  data text   not null,
  t    bigint not null
);
create table if not exists public.shadow_votes (
  id     text primary key,
  msg_id text not null,
  uid    text not null,
  opt    int  not null
);
create index if not exists shadow_votes_msg on public.shadow_votes (msg_id);
alter table public.shadow_media enable row level security;
alter table public.shadow_votes enable row level security;

-- Update: edit and delete your own messages
alter table public.shadow_messages add column if not exists uid text, add column if not exists edited bigint;
alter table public.shadow_dms add column if not exists edited bigint;

-- LearnXD: mentors, subscriptions, ratings
create table if not exists public.shadow_mentors (
  id       text primary key,
  code     text    not null,
  sub      text    not null,
  headline text    not null,
  bio      text    not null,
  price    numeric not null default 3.99,
  slots    int     not null default 5,
  status   text    not null,
  created  bigint  not null,
  students int     not null default 0,
  rsum     int     not null default 0,
  rcount   int     not null default 0
);
create table if not exists public.shadow_subs (
  id      text primary key,
  student text   not null,
  mentor  text   not null,
  created bigint not null
);
create table if not exists public.shadow_reviews (
  id      text primary key,
  student text   not null,
  mentor  text   not null,
  name    text   not null,
  stars   int    not null,
  text    text,
  t       bigint not null
);
create index if not exists shadow_mentors_sub on public.shadow_mentors (status, sub);
create index if not exists shadow_subs_student on public.shadow_subs (student);
create index if not exists shadow_subs_mentor on public.shadow_subs (mentor);
create index if not exists shadow_reviews_mentor on public.shadow_reviews (mentor, t desc);
alter table public.shadow_mentors enable row level security;
alter table public.shadow_subs enable row level security;
alter table public.shadow_reviews enable row level security;
