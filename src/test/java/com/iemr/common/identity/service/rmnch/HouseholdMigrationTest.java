package com.iemr.common.identity.service.rmnch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.time.LocalDateTime;

import org.junit.jupiter.api.Test;

import com.iemr.common.identity.data.rmnch.HouseholdMigrationLog;
import com.iemr.common.identity.data.rmnch.RMNCHHouseHoldDetails;

/** FLW-1250 Migrant Household rules applied in syncDataToAmrit. */
class HouseholdMigrationTest {

	private static final Timestamp NOW = Timestamp.valueOf(LocalDateTime.of(2026, 12, 24, 12, 0));
	private static final Timestamp REGISTERED = Timestamp.valueOf(LocalDateTime.of(2026, 12, 1, 10, 0));

	private static RMNCHHouseHoldDetails household(Integer total, Boolean migrant, String status) {
		RMNCHHouseHoldDetails h = new RMNCHHouseHoldDetails();
		h.setHouseoldId(1795505567251L);
		h.setCreatedBy("asha1");
		h.setCreatedDate(REGISTERED);
		h.setProviderServiceMapID(13);
		h.setTotalHhMembers(total);
		h.setIsMigrantHousehold(migrant);
		h.setMigrationStatus(status);
		return h;
	}

	private static RMNCHHouseHoldDetails savedMigrantIn(int total) {
		RMNCHHouseHoldDetails s = household(total, true, "MIGRANT_IN");
		s.setMigrantInDate(REGISTERED);
		s.setMigrationStatusUpdatedBy("asha1");
		return s;
	}

	@Test
	void newMigrantHouseholdIsMigrantInFromItsRegistrationDateAndLogged() {
		RMNCHHouseHoldDetails in = household(4, true, null);
		HouseholdMigrationLog log = HouseholdMigration.apply(in, null, 0, NOW);
		assertEquals("MIGRANT_IN", in.getMigrationStatus());
		assertEquals(REGISTERED, in.getMigrantInDate());
		assertNotNull(log);
		assertEquals("MIGRANT_IN", log.getMigrationStatus());
		assertEquals(REGISTERED, log.getStatusDate());
		assertEquals("asha1", log.getChangedBy());
		assertEquals(13, log.getProviderServiceMapID());
	}

	@Test
	void sameStatusResentWritesNoLog() {
		RMNCHHouseHoldDetails in = household(4, true, "MIGRANT_IN");
		assertNull(HouseholdMigration.apply(in, savedMigrantIn(4), 2, NOW));
		assertEquals(REGISTERED, in.getMigrantInDate());
	}

	@Test
	void migrantOutWithTodayIsSavedAndLogged() {
		RMNCHHouseHoldDetails in = household(4, true, "MIGRANT_OUT");
		in.setMigrantOutDate(NOW);
		in.setModifiedBy("asha2");
		HouseholdMigrationLog log = HouseholdMigration.apply(in, savedMigrantIn(4), 2, NOW);
		assertEquals("MIGRANT_OUT", in.getMigrationStatus());
		assertEquals(NOW, in.getMigrantOutDate());
		assertEquals("asha2", in.getMigrationStatusUpdatedBy());
		assertEquals("MIGRANT_OUT", log.getMigrationStatus());
		assertEquals(NOW, log.getStatusDate());
	}

	@Test
	void migrantOutInTheFutureOrBeforeRegistrationKeepsMigrantIn() {
		RMNCHHouseHoldDetails future = household(4, true, "MIGRANT_OUT");
		future.setMigrantOutDate(Timestamp.valueOf(LocalDateTime.of(2026, 12, 25, 9, 0)));
		assertNull(HouseholdMigration.apply(future, savedMigrantIn(4), 2, NOW));
		assertEquals("MIGRANT_IN", future.getMigrationStatus());
		assertNull(future.getMigrantOutDate());

		RMNCHHouseHoldDetails early = household(4, true, "MIGRANT_OUT");
		early.setMigrantOutDate(Timestamp.valueOf(LocalDateTime.of(2026, 11, 30, 9, 0)));
		assertNull(HouseholdMigration.apply(early, savedMigrantIn(4), 2, NOW));
		assertEquals("MIGRANT_IN", early.getMigrationStatus());
	}

	@Test
	void migrantOutWithoutDateUsesToday() {
		RMNCHHouseHoldDetails in = household(4, true, "Migrant Out");
		HouseholdMigration.apply(in, savedMigrantIn(4), 2, NOW);
		assertEquals("MIGRANT_OUT", in.getMigrationStatus());
		assertEquals(NOW, in.getMigrantOutDate());
	}

	@Test
	void switchingBackOnRestoresMigrantInAndClearsTheOutDate() {
		RMNCHHouseHoldDetails saved = savedMigrantIn(4);
		saved.setMigrationStatus("MIGRANT_OUT");
		saved.setMigrantOutDate(NOW);
		RMNCHHouseHoldDetails in = household(4, true, "MIGRANT_IN");
		HouseholdMigrationLog log = HouseholdMigration.apply(in, saved, 2, NOW);
		assertEquals("MIGRANT_IN", in.getMigrationStatus());
		assertNull(in.getMigrantOutDate());
		assertEquals("MIGRANT_IN", log.getMigrationStatus());
	}

	@Test
	void totalBelowRegisteredOrOutOfRangeKeepsTheSavedTotal() {
		RMNCHHouseHoldDetails below = household(1, true, "MIGRANT_IN");
		HouseholdMigration.apply(below, savedMigrantIn(5), 2, NOW);
		assertEquals(5, below.getTotalHhMembers());

		RMNCHHouseHoldDetails tooMany = household(31, true, "MIGRANT_IN");
		HouseholdMigration.apply(tooMany, savedMigrantIn(5), 2, NOW);
		assertEquals(5, tooMany.getTotalHhMembers());

		RMNCHHouseHoldDetails raised = household(5, true, "MIGRANT_IN");
		HouseholdMigration.apply(raised, savedMigrantIn(4), 2, NOW);
		assertEquals(5, raised.getTotalHhMembers());
	}

	@Test
	void newHouseholdWithBadTotalGetsAValidOne() {
		RMNCHHouseHoldDetails zero = household(0, false, null);
		HouseholdMigration.apply(zero, null, 0, NOW);
		assertEquals(1, zero.getTotalHhMembers());
	}

	@Test
	void oldAppWithoutTheFieldsKeepsTheSavedValues() {
		RMNCHHouseHoldDetails saved = savedMigrantIn(4);
		saved.setMigrationStatus("MIGRANT_OUT");
		saved.setMigrantOutDate(NOW);
		RMNCHHouseHoldDetails in = household(null, null, null);
		assertNull(HouseholdMigration.apply(in, saved, 2, NOW));
		assertEquals(4, in.getTotalHhMembers());
		assertTrue(in.getIsMigrantHousehold());
		assertEquals("MIGRANT_OUT", in.getMigrationStatus());
		assertEquals(NOW, in.getMigrantOutDate());
		assertEquals(REGISTERED, in.getMigrantInDate());
	}

	@Test
	void regularHouseholdHasNoStatusAndNoLog() {
		RMNCHHouseHoldDetails in = household(3, false, "MIGRANT_IN");
		assertNull(HouseholdMigration.apply(in, null, 0, NOW));
		assertFalse(in.getIsMigrantHousehold());
		assertNull(in.getMigrationStatus());
	}

	@Test
	void unknownStatusKeepsTheSavedOne() {
		RMNCHHouseHoldDetails in = household(4, true, "LEFT");
		assertNull(HouseholdMigration.apply(in, savedMigrantIn(4), 2, NOW));
		assertEquals("MIGRANT_IN", in.getMigrationStatus());
	}
}
