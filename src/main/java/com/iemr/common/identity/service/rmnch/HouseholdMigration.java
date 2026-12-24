/*
* AMRIT – Accessible Medical Records via Integrated Technology
* Integrated EHR (Electronic Health Records) Solution
*
* Copyright (C) "Piramal Swasthya Management and Research Institute"
*
* This file is part of AMRIT.
*
* This program is free software: you can redistribute it and/or modify
* it under the terms of the GNU General Public License as published by
* the Free Software Foundation, either version 3 of the License, or
* (at your option) any later version.
*
* This program is distributed in the hope that it will be useful,
* but WITHOUT ANY WARRANTY; without even the implied warranty of
* MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
* GNU General Public License for more details.
*
* You should have received a copy of the GNU General Public License
* along with this program.  If not, see https://www.gnu.org/licenses/.
*/
package com.iemr.common.identity.service.rmnch;

import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.Locale;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.iemr.common.identity.data.rmnch.HouseholdMigrationLog;
import com.iemr.common.identity.data.rmnch.RMNCHHouseHoldDetails;

/**
 * FLW-1250 Migrant Household rules applied to a household received in syncDataToAmrit, before it is
 * saved. An offline batch is never rejected for one household: a value that breaks a rule keeps the
 * saved value (or a safe default for a new household) and a warning is logged.
 */
final class HouseholdMigration {

	static final String MIGRANT_IN = "MIGRANT_IN";
	static final String MIGRANT_OUT = "MIGRANT_OUT";
	static final int MIN_MEMBERS = 1;
	static final int MAX_MEMBERS = 30;

	private static final Logger logger = LoggerFactory.getLogger(HouseholdMigration.class);

	private HouseholdMigration() {
	}

	/**
	 * Applies the rules to {@code in} (changed in place) and returns the status-change log row to save,
	 * or null when the status did not change.
	 *
	 * @param in         household as received
	 * @param saved      the same household as stored, or null for a new one
	 * @param registered members registered in it now (this push's members included)
	 * @param now        time of this sync
	 */
	static HouseholdMigrationLog apply(RMNCHHouseHoldDetails in, RMNCHHouseHoldDetails saved, long registered,
			Timestamp now) {
		Long hh = in.getHouseoldId();

		// An app build without the feature sends none of the migrant fields: keep what is stored,
		// as keepSavedHousehold does for beneficiaries (STOP-752).
		if (saved != null && in.getIsMigrantHousehold() == null && in.getMigrationStatus() == null) {
			in.setIsMigrantHousehold(saved.getIsMigrantHousehold());
			in.setMigrationStatus(saved.getMigrationStatus());
			in.setMigrantInDate(saved.getMigrantInDate());
			in.setMigrantOutDate(saved.getMigrantOutDate());
			in.setMigrationStatusUpdatedBy(saved.getMigrationStatusUpdatedBy());
		}
		applyTotal(in, saved, registered, hh);

		String savedStatus = saved == null ? null : normStatus(saved.getMigrationStatus());
		String status = normStatus(in.getMigrationStatus());
		if (in.getMigrationStatus() != null && status == null) {
			logger.warn("FLW-1250 household {}: unknown migrationStatus '{}', keeping '{}'", hh,
					in.getMigrationStatus(), savedStatus);
			status = savedStatus;
		}
		boolean migrant = Boolean.TRUE.equals(in.getIsMigrantHousehold()) || (in.getIsMigrantHousehold() == null
				&& status != null);
		if (!migrant) {
			// a regular household carries no migration status
			in.setIsMigrantHousehold(in.getIsMigrantHousehold() == null ? null : Boolean.FALSE);
			in.setMigrationStatus(null);
			in.setMigrantOutDate(null);
			return null;
		}
		in.setIsMigrantHousehold(Boolean.TRUE);
		if (status == null) {
			status = MIGRANT_IN; // "Yes" saves the household as Migrant In
		}

		Timestamp registeredOn = registrationDate(in, saved, now);
		if (in.getMigrantInDate() == null) {
			in.setMigrantInDate(saved != null && saved.getMigrantInDate() != null ? saved.getMigrantInDate()
					: registeredOn);
		}

		if (MIGRANT_OUT.equals(status)) {
			Timestamp out = in.getMigrantOutDate() == null ? now : in.getMigrantOutDate();
			String bad = day(out).isAfter(day(now)) ? "in the future"
					: registeredOn != null && day(out).isBefore(day(registeredOn)) ? "before the registration date"
							: null;
			if (bad != null) {
				logger.warn("FLW-1250 household {}: Date of moving out {} is {}, keeping status '{}'", hh, out, bad,
						savedStatus);
				status = savedStatus == null ? MIGRANT_IN : savedStatus;
				out = saved == null ? null : saved.getMigrantOutDate();
			}
			in.setMigrantOutDate(MIGRANT_OUT.equals(status) ? out : null);
		} else {
			in.setMigrantOutDate(null); // switched back to Migrant In
		}
		in.setMigrationStatus(status);

		if (status.equals(savedStatus)) {
			if (in.getMigrationStatusUpdatedBy() == null && saved != null) {
				in.setMigrationStatusUpdatedBy(saved.getMigrationStatusUpdatedBy());
			}
			return null; // same status re-sent (STOP-750: households come with every member push)
		}
		String by = firstNonBlank(in.getMigrationStatusUpdatedBy(), in.getModifiedBy(), in.getCreatedBy());
		in.setMigrationStatusUpdatedBy(by);

		HouseholdMigrationLog log = new HouseholdMigrationLog();
		log.setHouseoldId(hh);
		log.setMigrationStatus(status);
		log.setStatusDate(MIGRANT_OUT.equals(status) ? in.getMigrantOutDate() : in.getMigrantInDate());
		log.setChangedBy(by);
		log.setChangedDate(now);
		log.setProviderServiceMapID(in.getProviderServiceMapID());
		log.setVanID(in.getVanID());
		log.setParkingPlaceID(in.getParkingPlaceID());
		return log;
	}

	/** Total no. of family members: 1–30 and not below the members already registered. */
	private static void applyTotal(RMNCHHouseHoldDetails in, RMNCHHouseHoldDetails saved, long registered, Long hh) {
		Integer total = in.getTotalHhMembers();
		Integer kept = saved == null ? null : saved.getTotalHhMembers();
		if (total == null) {
			in.setTotalHhMembers(kept);
			return;
		}
		if (total >= MIN_MEMBERS && total <= MAX_MEMBERS && total >= registered) {
			return;
		}
		Integer fallback = kept != null && kept >= registered ? kept
				: (int) Math.min(MAX_MEMBERS, Math.max(MIN_MEMBERS, Math.max(registered, total)));
		logger.warn("FLW-1250 household {}: totalHhMembers {} is outside 1-30 or below the {} registered, saving {}",
				hh, total, registered, fallback);
		in.setTotalHhMembers(fallback);
	}

	/** MIGRANT_IN / MIGRANT_OUT from any case or spacing ("Migrant In", "migrant_out"); null if unknown. */
	static String normStatus(String s) {
		if (s == null) {
			return null;
		}
		String n = s.trim().toUpperCase(Locale.ROOT).replace(' ', '_').replace('-', '_');
		return MIGRANT_IN.equals(n) || MIGRANT_OUT.equals(n) ? n : null;
	}

	private static Timestamp registrationDate(RMNCHHouseHoldDetails in, RMNCHHouseHoldDetails saved, Timestamp now) {
		if (saved != null && saved.getCreatedDate() != null) {
			return saved.getCreatedDate();
		}
		return in.getCreatedDate() != null ? in.getCreatedDate() : now;
	}

	private static LocalDate day(Timestamp t) {
		return t.toLocalDateTime().toLocalDate();
	}

	private static String firstNonBlank(String... values) {
		for (String v : values) {
			if (v != null && !v.isBlank()) {
				return v;
			}
		}
		return null;
	}
}
