//! Static Rust port of upstream `AsciiWaveBackground`'s ambient ASCII field.
//! The browser version drifts and reacts to clicks; this keeps the same glyph
//! texture, noise blotches, diagonal wave brightness, center fade and alpha as
//! a deterministic backing bitmap for the native shell.

use std::sync::OnceLock;

const GLYPH_COUNT: usize = 62;
const FONT_CELL_W_LOGICAL: f64 = 8.0;
const LINE_HEIGHT_LOGICAL: f64 = 13.0;
const SCALE: usize = 1;
const CELL_W: usize = 8;
const CELL_H: usize = 13;
const PATCH_THRESHOLD_LOW: f64 = 0.4;
const PATCH_THRESHOLD_HIGH: f64 = 0.78;
const INK_ALPHA_MAX: f64 = 0.18;

pub const ASCII_TILE_WIDTH: f32 = 256.0;
pub const ASCII_TILE_HEIGHT: f32 = 208.0;
pub const ASCII_TILE_VARIANTS: usize = 16;

#[inline]
fn smoothstep(edge0: f64, edge1: f64, value: f64) -> f64 {
    let t = ((value - edge0) / (edge1 - edge0)).clamp(0.0, 1.0);
    t * t * (3.0 - 2.0 * t)
}

#[inline]
fn lerp(from: f64, to: f64, t: f64) -> f64 {
    from + (to - from) * t
}

#[inline]
fn hash3(x: i32, y: i32, z: i32) -> f64 {
    let mut h = x
        .wrapping_mul(374_761_393)
        .wrapping_add(y.wrapping_mul(668_265_263))
        .wrapping_add(z.wrapping_mul(1_274_126_177));
    h = (h ^ ((h as u32 >> 13) as i32)).wrapping_mul(1_274_126_177);
    ((h ^ ((h as u32 >> 16) as i32)) as u32) as f64 / 4_294_967_296.0
}

#[inline]
fn noise_plane(x0: i32, y0: i32, z: i32, fx: f64, fy: f64) -> f64 {
    lerp(
        lerp(hash3(x0, y0, z), hash3(x0 + 1, y0, z), fx),
        lerp(hash3(x0, y0 + 1, z), hash3(x0 + 1, y0 + 1, z), fx),
        fy,
    )
}

fn value_noise3(x: f64, y: f64, z: f64) -> f64 {
    let x0 = x.floor() as i32;
    let y0 = y.floor() as i32;
    let z0 = z.floor() as i32;
    let fx = smoothstep(0.0, 1.0, x - x0 as f64);
    let fy = smoothstep(0.0, 1.0, y - y0 as f64);
    lerp(
        noise_plane(x0, y0, z0, fx, fy),
        noise_plane(x0, y0, z0 + 1, fx, fy),
        smoothstep(0.0, 1.0, z - z0 as f64),
    )
}

/// First upstream field pattern ("blotches"), sampled at one settled time.
fn sample_field(x: f64, y: f64, t: f64) -> (f64, f64) {
    let noise = 0.68 * value_noise3(x / 190.0 + t * 0.1, y / 150.0 + t * -0.06, t * 0.18)
        + 0.32 * value_noise3(x / 70.0 - t * 0.08, y / 52.0, t * 0.35 + 17.0);
    let band_position = x * 0.8 + y * 0.6;
    let wave = 0.5 + 0.5 * (band_position / 70.0 - t * 1.3 + noise * 5.0).sin();
    let patch = smoothstep(
        PATCH_THRESHOLD_LOW,
        PATCH_THRESHOLD_HIGH,
        noise + 0.1 * (wave - 0.5),
    );
    (patch, wave)
}

pub struct AsciiWave {
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

fn atlas() -> &'static image::RgbaImage {
    static ATLAS: OnceLock<image::RgbaImage> = OnceLock::new();
    ATLAS.get_or_init(|| {
        image::load_from_memory_with_format(
            include_bytes!("../assets/ascii-wave-atlas.png"),
            image::ImageFormat::Png,
        )
        .expect("ascii wave atlas")
        .to_rgba8()
    })
}

/// Build one backing tile at logical resolution. `ink` is the theme ink RGB.
/// Sixteen independent shelf-sized variants exactly fill the first 1024×1024
/// atlas page, so wide windows can permute distinct fields without making the
/// atlas evict and re-upload a viewport-sized bitmap.
pub fn build_ascii_wave(ink: (u8, u8, u8), variant: usize) -> AsciiWave {
    let pane_w = ASCII_TILE_WIDTH as f64;
    let pane_h = ASCII_TILE_HEIGHT as f64;
    let width = (pane_w * SCALE as f64).round().max(1.0) as usize;
    let height = (pane_h * SCALE as f64).round().max(1.0) as usize;
    let cols = (pane_w / FONT_CELL_W_LOGICAL).ceil().max(1.0) as usize;
    let rows = (pane_h / LINE_HEIGHT_LOGICAL).ceil().max(1.0) as usize;
    let atlas = atlas();
    let mut rgba = vec![0u8; width * height * 4];
    // Fixed time in the same moving noise field. A deterministic field is better
    // for native snapshot tests than upstream's Math.random glyph/time seeds.
    let t = 15.0;

    for row in 0..rows {
        for col in 0..cols {
            let x = (col as f64 + 0.5) * FONT_CELL_W_LOGICAL;
            let y = (row as f64 + 0.5) * LINE_HEIGHT_LOGICAL;
            // Variants are exact 256×208 crops of one continuous 1024×832
            // upstream noise field. The hero permutes those crops per macroblock,
            // so a wide window gets distinct fields while the first macroblock
            // keeps the original continuous noise and wave bands.
            let vx = variant % 4;
            let vy = variant / 4;
            let ox = vx as f64 * ASCII_TILE_WIDTH as f64;
            let oy = vy as f64 * ASCII_TILE_HEIGHT as f64;
            let (patch, wave) = sample_field(x + ox, y + oy, t);
            let alpha = INK_ALPHA_MAX * patch * patch * (0.4 + 0.6 * wave);
            if alpha < 0.01 {
                continue;
            }
            let glyph_index = (hash3(
                col as i32 + vx as i32 * 32,
                row as i32 + vy as i32 * 16,
                99,
            ) * GLYPH_COUNT as f64) as usize;
            let glyph_x = glyph_index.min(GLYPH_COUNT - 1) * CELL_W;
            let base_x = col * CELL_W;
            let base_y = row * CELL_H;
            for gy in 0..CELL_H {
                let out_y = base_y + gy;
                if out_y >= height {
                    break;
                }
                for gx in 0..CELL_W {
                    let out_x = base_x + gx;
                    if out_x >= width {
                        break;
                    }
                    let glyph_alpha = atlas.get_pixel((glyph_x + gx) as u32, gy as u32)[3] as f64 / 255.0;
                    let out_alpha = (glyph_alpha * alpha * 255.0).round() as u8;
                    if out_alpha == 0 {
                        continue;
                    }
                    let at = (out_y * width + out_x) * 4;
                    rgba[at] = ink.0;
                    rgba[at + 1] = ink.1;
                    rgba[at + 2] = ink.2;
                    rgba[at + 3] = out_alpha;
                }
            }
        }
    }

    AsciiWave {
        width: width as u32,
        height: height as u32,
        rgba,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_matches_upstream_reference_values() {
        // Reference values produced by the exact TypeScript integer pipeline.
        assert_eq!(hash3(0, 0, 0), 0.0);
        assert!((hash3(-3, 7, 99) - 0.5637957870494574).abs() < 1e-15);
        assert!((hash3(126, 59, 99) - 0.7923096967861056).abs() < 1e-15);
    }

    #[test]
    fn wave_tile_has_sparse_visible_glyph_cells() {
        let wave = build_ascii_wave((245, 245, 245), 0);
        assert_eq!(wave.width, 256);
        assert_eq!(wave.height, 208);
        let cell_w = 16usize;
        let cell_h = 26usize;
        let cols = wave.width as usize / cell_w;
        let rows = wave.height as usize / cell_h;
        let mut visible = 0usize;
        for variant in 0..ASCII_TILE_VARIANTS {
            let wave = build_ascii_wave((245, 245, 245), variant);
            for row in 0..rows {
                for col in 0..cols {
                    let mut any = false;
                    'px: for yy in (row * cell_h)..((row + 1) * cell_h).min(wave.height as usize) {
                        for xx in (col * cell_w)..((col + 1) * cell_w).min(wave.width as usize) {
                            if wave.rgba[(yy * wave.width as usize + xx) * 4 + 3] > 0 {
                                any = true;
                                break 'px;
                            }
                        }
                    }
                    if any {
                        visible += 1;
                    }
                }
            }
        }
        assert!(visible > 120, "visible cells: {visible}");
        assert!(visible < cols * rows * ASCII_TILE_VARIANTS / 2, "too dense: {visible}");
    }

    #[test]
    fn wave_variants_are_distinct() {
        let first = build_ascii_wave((245, 245, 245), 0);
        let second = build_ascii_wave((245, 245, 245), 1);
        assert_ne!(first.rgba, second.rgba, "variants must not reuse one obvious noise field");
    }
}
