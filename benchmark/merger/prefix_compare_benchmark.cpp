// start Anybase changes
// Isolated comparison experiment; does not model ART pointer chasing or buffer access.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <random>
#include <vector>

using byte = unsigned char;
using Compare = bool (*)(const byte *, const byte *, size_t);

template <class T>
static T LoadPrefix(const byte *p) {
	T result;
	std::memcpy(&result, p, sizeof(result));
	return result;
}

__attribute__((noinline)) static bool Bytewise(const byte *a, const byte *b, size_t n) {
	for (size_t i = 0; i < n; i++) {
		if (a[i] != b[i]) return false;
	}
	return true;
}
__attribute__((noinline)) static bool Memcmp(const byte *a, const byte *b, size_t n) {
	return std::memcmp(a, b, n) == 0;
}
__attribute__((noinline)) static bool Wide(const byte *a, const byte *b, size_t n) {
	while (n >= 8) {
		if (LoadPrefix<uint64_t>(a) != LoadPrefix<uint64_t>(b)) return false;
		a += 8;
		b += 8;
		n -= 8;
	}
	if (n >= 4) {
		if (LoadPrefix<uint32_t>(a) != LoadPrefix<uint32_t>(b)) return false;
		a += 4;
		b += 4;
		n -= 4;
	}
	if (n >= 2) {
		if (LoadPrefix<uint16_t>(a) != LoadPrefix<uint16_t>(b)) return false;
		a += 2;
		b += 2;
		n -= 2;
	}
	return !n || *a == *b;
}
__attribute__((noinline)) static bool Edges(const byte *a, const byte *b, size_t n) {
	if (n > 16) return std::memcmp(a, b, n) == 0;
	if (n >= 8) return LoadPrefix<uint64_t>(a) == LoadPrefix<uint64_t>(b) &&
	                   LoadPrefix<uint64_t>(a + n - 8) == LoadPrefix<uint64_t>(b + n - 8);
	if (n >= 4) return LoadPrefix<uint32_t>(a) == LoadPrefix<uint32_t>(b) &&
	                   LoadPrefix<uint32_t>(a + n - 4) == LoadPrefix<uint32_t>(b + n - 4);
	if (n >= 2) return LoadPrefix<uint16_t>(a) == LoadPrefix<uint16_t>(b) &&
	                   LoadPrefix<uint16_t>(a + n - 2) == LoadPrefix<uint16_t>(b + n - 2);
	return !n || *a == *b;
}

int main(int argc, char **) {
	std::mt19937 rng(20261021);
	const size_t count = 32768;
	const Compare methods[] = {Bytewise, Memcmp, Wide, Edges};
	const char *names[] = {"bytewise", "memcmp", "wide", "edges"};
	// Exact-sized buffers also support an ASan/UBSan run without the timing experiment.
	for (size_t n = 0; n <= 239; n++) {
		for (size_t offset = 0; offset < 8; offset++) {
			std::vector<byte> a(n + offset + 1, 0x55), b = a;
			auto lhs = a.data() + offset + 1;
			auto rhs = b.data() + offset + 1;
			for (size_t pos = 0; pos <= n; pos++) {
				if (pos < n) rhs[pos] ^= 1;
				for (auto method : methods) {
					if (method(lhs, rhs, n) != (pos == n)) return 1;
				}
				if (pos < n) rhs[pos] ^= 1;
			}
		}
	}
	if (argc > 1) {
		std::cerr << "Verified lengths 0..239, all mismatch positions, alignments 0..7, exact-sized buffers\n";
		return 0;
	}
	volatile size_t checksum = 0;
	std::cout << "length,case,repeat,method,ns_per_compare\n";
	for (size_t n : {size_t(0), size_t(1), size_t(2), size_t(3), size_t(4), size_t(7), size_t(8),
	                 size_t(12), size_t(13), size_t(15), size_t(16), size_t(31), size_t(63), size_t(239)}) {
		for (int mismatch = 0; mismatch < 4; mismatch++) {
			std::vector<byte> a(count * 256), b(count * 256);
			for (size_t i = 0; i < a.size(); i++) a[i] = byte(rng());
			b = a;
			if (n && mismatch) {
				for (size_t i = 0; i < count; i++) {
					size_t pos = mismatch == 1 ? 0 : mismatch == 2 ? n / 2 : n - 1;
					b[i * 256 + (i % 8) + pos] ^= 1;
				}
			}
			for (int repeat = 0; repeat < 3; repeat++) {
				// Rotate method order to avoid always giving one candidate a warmer cache.
				for (int m = 0; m < 4; m++) {
					int method = (m + repeat) % 4;
					size_t hits = 0;
					auto begin = std::chrono::steady_clock::now();
					for (int pass = 0; pass < 8; pass++) {
						for (size_t i = 0; i < count; i++) {
							auto offset = i * 256 + i % 8;
							hits += methods[method](a.data() + offset, b.data() + offset, n);
						}
					}
					auto ns = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - begin).count();
					if (hits != (n && mismatch ? 0 : count * 8)) return 1;
					checksum += hits;
					std::cout << n << ',' << mismatch << ',' << repeat << ',' << names[method] << ','
					          << ns / (count * 8) << '\n';
				}
			}
		}
	}
	std::cerr << "Verified comparison results; checksum=" << checksum << '\n';
}
// end Anybase changes
