# KMDW Frontend Preview

A simple React + Vite dashboard UI for the Group 5 KMDW project.

## Run locally

```bash
cd frontend
npm install
npm run dev
```

Open the local URL printed by Vite.

## Included

- Dashboard overview cards
- CSV, JSON, and TXT file picker + drag-and-drop
- File activity preview/search
- Stage → Bronze → Silver → Gold pipeline visual
- Responsive sidebar and dashboard layout

## Important

This is a frontend-only preview. Selecting files updates the local UI only; it does **not** upload them to Supabase. Supabase and Kafka integration should be added once the backend/API contract is ready.

The `package.json` versions are based on the environment described in the conversation. If npm reports a version unavailable in your registry, install compatible current React, React DOM, Vite, and `@vitejs/plugin-react` versions.
