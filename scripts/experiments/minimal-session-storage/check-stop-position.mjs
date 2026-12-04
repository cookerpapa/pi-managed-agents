// Capture a view once at click time; a retry must use the saved position.
export const positionOf = ({ historyFlow, position }) => ({ historyFlow, offset: position });
export async function browserPosition(api, session) {
  return positionOf(await api.getSessionWorkStatus(session));
}
export async function controlPosition(inputs, scope) {
  return positionOf(await inputs.workStatus(scope));
}
