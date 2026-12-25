// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

// SassabyOption configures OpenSassaby.
type SassabyOption func(*sassabyConfig)

type sassabyConfig struct {
	controlSocket string
}

// WithControlSocket selects the Sassaby Unix control socket used for atomic
// transactions. When omitted, OpenSassaby reads SASSABY_SOCKET.
func WithControlSocket(path string) SassabyOption {
	return func(config *sassabyConfig) { config.controlSocket = path }
}
