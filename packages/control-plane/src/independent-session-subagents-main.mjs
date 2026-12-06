import { serve } from "../../../scripts/serving/independent-session/process.mjs";
import { startSessionCommandController } from "../../../scripts/serving/independent-session/subagents.mjs";
await serve(startSessionCommandController);
