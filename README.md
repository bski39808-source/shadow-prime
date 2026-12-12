# Shadow Prime
Real-time chat with vanishing messages. Needs Node 18+.

    npm install
    npm start        # then open http://localhost:3000

## Using Supabase (optional)
1. Run `schema.sql` in your Supabase SQL editor.
2. Copy `.env.example` to `.env` and paste your Project URL and service_role key.
3. `npm start`. The first line should say "storage: Supabase".

Never share the service_role key or put it in the `public` folder. `.env` stays on your machine/server.
