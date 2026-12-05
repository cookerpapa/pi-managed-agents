import { installIndependentSessionLeases } from "./independent-session-leases.mjs";
import { installReviewedHistory } from "../../serving/independent-session/reviewed-history.mjs";

export async function installIndependentFixture(db) {
  await installIndependentSessionLeases(db);
  await installReviewedHistory(db, { serving: false });
}
