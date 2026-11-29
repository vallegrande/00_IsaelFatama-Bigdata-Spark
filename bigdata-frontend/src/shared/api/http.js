export async function request(path, options) {
  let response
  try {
    response = await fetch(path, options)
  } catch {
    throw new Error('No se pudo conectar con el backend. Verifique que esté encendido en el puerto 8080.')
  }
  if (!response.ok) {
    let detail = `Error ${response.status}`
    try {
      detail = (await response.json()).detail ?? detail
    } catch {
      detail = `Error ${response.status}`
    }
    throw new Error(detail)
  }
  const type = response.headers.get('content-type') ?? ''
  return type.includes('json') ? response.json() : response.text()
}

export function postJson(path, body) {
  return request(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
}
