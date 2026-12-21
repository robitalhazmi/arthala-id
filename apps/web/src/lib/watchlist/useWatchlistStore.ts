"use client";

import { useSyncExternalStore } from "react";

import type { WatchlistItem } from "@/lib/api/types";
import {
  buildDefaultLocalWatchlist,
  loadStoredLocalWatchlist,
  loadStoredSession,
  LOCAL_WATCHLIST_STORAGE_KEY,
  saveStoredLocalWatchlist,
  saveStoredSession,
  SESSION_STORAGE_KEY,
  type WebUserSession,
} from "@/lib/watchlist/session";

const sessionListeners = new Set<() => void>();
const watchlistListeners = new Set<() => void>();

let cachedSessionRaw: string | null | undefined;
let cachedSessionValue: WebUserSession | null = null;

let cachedWatchlistRaw: string | null | undefined;
let cachedWatchlistValue: WatchlistItem[] = buildDefaultLocalWatchlist();

const SERVER_WATCHLIST_SNAPSHOT: WatchlistItem[] = [];

function readSessionSnapshot(): WebUserSession | null {
  try {
    const raw = window.localStorage.getItem(SESSION_STORAGE_KEY);
    if (raw === cachedSessionRaw) {
      return cachedSessionValue;
    }
    cachedSessionRaw = raw;
    cachedSessionValue = loadStoredSession();
    return cachedSessionValue;
  } catch {
    return cachedSessionValue;
  }
}

function readLocalWatchlistSnapshot(): WatchlistItem[] {
  try {
    const raw = window.localStorage.getItem(LOCAL_WATCHLIST_STORAGE_KEY);
    if (raw === cachedWatchlistRaw) {
      return cachedWatchlistValue;
    }
    cachedWatchlistRaw = raw;
    cachedWatchlistValue = loadStoredLocalWatchlist();
    return cachedWatchlistValue;
  } catch {
    return cachedWatchlistValue;
  }
}

function subscribeSession(callback: () => void): () => void {
  sessionListeners.add(callback);
  const onStorage = (event: StorageEvent) => {
    if (event.key === null || event.key === SESSION_STORAGE_KEY) {
      cachedSessionRaw = undefined;
      callback();
    }
  };
  window.addEventListener("storage", onStorage);
  return () => {
    sessionListeners.delete(callback);
    window.removeEventListener("storage", onStorage);
  };
}

function subscribeLocalWatchlist(callback: () => void): () => void {
  watchlistListeners.add(callback);
  const onStorage = (event: StorageEvent) => {
    if (event.key === null || event.key === LOCAL_WATCHLIST_STORAGE_KEY) {
      cachedWatchlistRaw = undefined;
      callback();
    }
  };
  window.addEventListener("storage", onStorage);
  return () => {
    watchlistListeners.delete(callback);
    window.removeEventListener("storage", onStorage);
  };
}

export function setWebSession(next: WebUserSession | null): void {
  saveStoredSession(next);
  cachedSessionRaw = undefined;
  cachedSessionValue = next;
  for (const listener of sessionListeners) {
    listener();
  }
}

export function setLocalWatchlistItems(next: WatchlistItem[]): void {
  saveStoredLocalWatchlist(next);
  cachedWatchlistRaw = undefined;
  cachedWatchlistValue = next;
  for (const listener of watchlistListeners) {
    listener();
  }
}

export function useWebSession(): WebUserSession | null {
  return useSyncExternalStore(
    subscribeSession,
    readSessionSnapshot,
    () => null,
  );
}

export function useLocalWatchlist(): WatchlistItem[] {
  return useSyncExternalStore(
    subscribeLocalWatchlist,
    readLocalWatchlistSnapshot,
    () => SERVER_WATCHLIST_SNAPSHOT,
  );
}
