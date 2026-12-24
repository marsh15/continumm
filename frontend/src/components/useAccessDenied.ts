import { useRef } from "react";
import { ApiError } from "../api/client";

/**
 * True once the service answers 401 or 404, until a later request succeeds.
 * Every other failed refetch leaves already loaded data on screen.
 */
export function useAccessDenied(query: { error: unknown; isSuccess: boolean }): boolean {
  const denied = useRef(false);
  const { error } = query;
  if (error instanceof ApiError && (error.status === 401 || error.status === 404)) denied.current = true;
  else if (query.isSuccess) denied.current = false;
  return denied.current;
}
