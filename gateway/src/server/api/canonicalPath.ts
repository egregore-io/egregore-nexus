/**
 * One canonical identity for a REST request path, shared by the `/api/v1` edge (identity,
 * route policy, edge-owned handlers) and the pure router.
 *
 * Trailing slashes are not significant and are stripped. An empty interior segment (`//`, or
 * an empty path parameter) is never an alias of another route: the path has no canonical form
 * and the request must be refused before identity, policy or dispatch. Collapsing such
 * segments in one layer but not another lets a request match a weaker policy and a stronger
 * handler at the same time.
 */
export function canonicalApiPath(pathname: string): string | null {
  const trimmed = pathname.replace(/\/+$/, "") || "/";
  if (trimmed === "/") return trimmed;
  if (!trimmed.startsWith("/")) return null;
  return trimmed.slice(1).split("/").includes("") ? null : trimmed;
}
