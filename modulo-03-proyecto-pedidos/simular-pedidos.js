// simular-pedidos.js — dispara pedidos contra la API para ver el flujo completo.
// Ejecuta con: npm run simular
const CLIENTES = ['ana', 'bruno', 'carla', 'david'];
const SKUS = ['sku-1', 'sku-2', 'sku-3'];

const azar = (arr) => arr[Math.floor(Math.random() * arr.length)];

async function main() {
  for (let i = 0; i < 20; i++) {
    const body = {
      clienteId: azar(CLIENTES),
      items: [{ sku: azar(SKUS), cantidad: 1 + Math.floor(Math.random() * 3), precio: 10 }],
    };

    const res = await fetch('http://localhost:3000/pedidos', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });

    const data = await res.json();
    console.log(`${res.status} →`, data);
    await new Promise((r) => setTimeout(r, 300));
  }
}

main().catch((err) => {
  console.error('¿Está corriendo la API? (npm run api)', err.message);
  process.exit(1);
});
