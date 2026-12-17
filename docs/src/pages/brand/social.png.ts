import sharp from 'sharp';

export async function GET() {
  const image = await sharp('public/brand/logo.svg', { density: 288 })
    .resize(1200, 600, { fit: 'contain', background: 'white' })
    .flatten({ background: 'white' })
    .png()
    .toBuffer();

  return new Response(new Uint8Array(image), { headers: { 'Content-Type': 'image/png' } });
}
