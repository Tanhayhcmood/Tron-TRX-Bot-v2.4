'use strict';
const crypto = require('crypto');

/** Constant-time string comparison that can never throw (compares SHA-256 digests, so length/encoding never matter). */
function tokenMatches(given, expected) {
  if (typeof given !== 'string' || typeof expected !== 'string' || expected.length === 0) return false;
  const a = crypto.createHash('sha256').update(given, 'utf8').digest();
  const b = crypto.createHash('sha256').update(expected, 'utf8').digest();
  return crypto.timingSafeEqual(a, b);
}

module.exports = { tokenMatches };
