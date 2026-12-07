export function render(greeting, name) {
  return Response.json({ message: `${greeting}, ${name}!` });
}
