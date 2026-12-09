package com.iemr.common.identity.service.rmnch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import com.iemr.common.identity.data.rmnch.BenAnthropometryDetail;
import com.iemr.common.identity.data.rmnch.RMNCHBeneficiaryDetailsRmnch;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiarydetail;
import com.iemr.common.identity.repo.BenDetailRepo;
import com.iemr.common.identity.repo.rmnch.BenAnthropometryRepo;
import com.iemr.common.identity.repo.rmnch.BenPhysicalVitalRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBeneficiaryDetailsRmnchRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBornBirthDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHCBACDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHHouseHoldDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHMBenRegIdMapRepo;

/**
 * STOP-752 (camp 461, 1 Dec 2026): TG-220 registered household members; TG-218's tablet had pulled
 * them before TG-220's full push arrived (no household, relation "Other", position 0) and re-sent
 * that copy after a TB screening / vitals save, which replaced the saved row and turned the members
 * into Non-HH. A copy like that must not change any saved detail; its vitals must still be saved.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RmnchDataSyncServiceImplStaleCopyTest {

	private static final long BEN_ID = 710820390785L;
	private static final BigInteger REG_ID = BigInteger.valueOf(1506300L);
	private static final long HOUSEHOLD = 1796027185150L;
	private static final String REGISTRANT = "TG-220";
	private static final String OTHER_TABLET = "TG-218";
	private static final Timestamp REGISTERED = Timestamp.valueOf("2026-11-30 00:00:00");
	private static final Timestamp CREATED = Timestamp.valueOf("2026-11-30 14:34:19");

	@Mock
	private RMNCHBeneficiaryDetailsRmnchRepo rMNCHBeneficiaryDetailsRmnchRepo;
	@Mock
	private RMNCHBornBirthDetailsRepo rMNCHBornBirthDetailsRepo;
	@Mock
	private RMNCHCBACDetailsRepo rMNCHCBACDetailsRepo;
	@Mock
	private RMNCHHouseHoldDetailsRepo rMNCHHouseHoldDetailsRepo;
	@Mock
	private RMNCHBenDetailsRepo rMNCHBenDetailsRepo;
	@Mock
	private RMNCHMBenRegIdMapRepo rMNCHMBenRegIdMapRepo;
	@Mock
	private BenAnthropometryRepo benAnthropometryRepo;
	@Mock
	private BenPhysicalVitalRepo benPhysicalVitalRepo;
	@Mock
	private BenDetailRepo benDetailRepo;

	@InjectMocks
	private RmnchDataSyncServiceImpl service;

	private RMNCHMBeneficiarydetail savedDetails;

	@BeforeEach
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void setUp() {
		when(rMNCHMBenRegIdMapRepo.getRegID(any())).thenReturn(REG_ID);
		when(rMNCHBeneficiaryDetailsRmnchRepo.saveAll(any()))
				.thenAnswer(inv -> new ArrayList<>((Collection) inv.getArgument(0)));
		when(rMNCHBenDetailsRepo.saveAll(any())).thenAnswer(inv -> new ArrayList<>((Collection) inv.getArgument(0)));
		when(benAnthropometryRepo.save(any())).thenAnswer(inv -> inv.getArgument(0));
		when(benPhysicalVitalRepo.save(any())).thenAnswer(inv -> inv.getArgument(0));

		savedDetails = new RMNCHMBeneficiarydetail();
		savedDetails.setFirstName("Test");
		savedDetails.setLastName("Guest");
		savedDetails.setMaritalstatus("Married");
		savedDetails.setMaritalstatusId(2);
		when(rMNCHBenDetailsRepo.getByBenRegID(any())).thenReturn(List.of(savedDetails));
	}

	/** Row saved from the registrant's full push: a Guest in a household. */
	private RMNCHBeneficiaryDetailsRmnch savedHouseholdMember() {
		RMNCHBeneficiaryDetailsRmnch saved = new RMNCHBeneficiaryDetailsRmnch();
		saved.setBeneficiaryDetails_RmnchId(BigInteger.valueOf(9001L));
		saved.setBenficieryid(BigInteger.valueOf(BEN_ID));
		saved.setBenRegId(REG_ID);
		saved.setHouseoldId(HOUSEHOLD);
		saved.setFamilyHeadRelation("Guest");
		saved.setFamilyHeadRelationPosition(21);
		saved.setMobilenoofRelation("Family Head");
		saved.setMobilenoofRelationId(5);
		saved.setIsMarried(true);
		saved.setDateMarriage(Timestamp.valueOf("2005-05-01 00:00:00"));
		saved.setReproductiveStatus("Eligible Couple");
		saved.setRegistrationDate(REGISTERED);
		saved.setCreatedDate(CREATED);
		saved.setCreatedBy(REGISTRANT);
		saved.setLatitude(new BigDecimal("19.5004900"));
		saved.setLongitude(new BigDecimal("78.8478533"));
		saved.setDigipin("497MF2KT69");
		saved.setVanID(461);
		when(rMNCHBeneficiaryDetailsRmnchRepo.getByRegID(any())).thenReturn(List.of(saved));
		return saved;
	}

	/** Row saved for a Non-HH beneficiary living in an institution. */
	private void savedNonHH() {
		RMNCHBeneficiaryDetailsRmnch saved = new RMNCHBeneficiaryDetailsRmnch();
		saved.setBeneficiaryDetails_RmnchId(BigInteger.valueOf(9002L));
		saved.setBenficieryid(BigInteger.valueOf(BEN_ID));
		saved.setPlaceOfCurrentLiving("EDUCATIONAL_INSTITUTION");
		saved.setInstitutionName("ZPHS Narnoor");
		saved.setFamilyHeadRelation("Self");
		saved.setIsMarried(true);
		saved.setRegistrationDate(REGISTERED);
		saved.setCreatedDate(CREATED);
		saved.setCreatedBy(REGISTRANT);
		when(rMNCHBeneficiaryDetailsRmnchRepo.getByRegID(any())).thenReturn(List.of(saved));
	}

	/** What TG-218's tablet sent on 1 Dec 16:05 for TG-220's registrations (plus a weight). */
	private static String staleCopyFrom(String pushedBy) {
		return "{\"beneficiaryDetails\":[{\"benficieryid\":" + BEN_ID + ",\"firstName\":\"Test\",\"lastName\":\"Guest\","
				+ "\"familyHeadRelation\":\"Other\",\"familyHeadRelationPosition\":0,\"isMarried\":false,"
				+ "\"mobilenoofRelationId\":0,\"isNonHH\":true,\"serverUpdatedStatus\":2,\"weight\":42.0,"
				+ "\"registrationDate\":\"2026-12-01T09:01:23.000Z\",\"createdDate\":\"2026-12-01T09:01:23.000Z\","
				+ "\"createdBy\":\"" + REGISTRANT + "\",\"VanID\":461,"
				+ "\"i_bendemographics\":{\"createdBy\":\"" + pushedBy + "\",\"latitude\":0.0,\"longitude\":0.0},"
				+ "\"Processed\":\"U\"}]}";
	}

	/** The registrant's own push for the same beneficiary; {@code household} may be empty. */
	private static String registrantPush(String household, String extra) {
		return "{\"beneficiaryDetails\":[{\"benficieryid\":" + BEN_ID + "," + household + extra
				+ "\"registrationDate\":\"2026-11-30T00:00:00.000Z\",\"createdDate\":\"2026-11-30T14:34:19.000Z\","
				+ "\"createdBy\":\"" + REGISTRANT + "\",\"VanID\":461,"
				+ "\"i_bendemographics\":{\"createdBy\":\"" + REGISTRANT + "\"},\"Processed\":\"U\"}]}";
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	private RMNCHBeneficiaryDetailsRmnch savedRmnch() {
		ArgumentCaptor<Iterable> captor = ArgumentCaptor.forClass(Iterable.class);
		verify(rMNCHBeneficiaryDetailsRmnchRepo).saveAll(captor.capture());
		List<RMNCHBeneficiaryDetailsRmnch> out = new ArrayList<>();
		((Iterable<RMNCHBeneficiaryDetailsRmnch>) captor.getValue()).forEach(out::add);
		assertEquals(1, out.size());
		return out.get(0);
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	private List<RMNCHMBeneficiarydetail> savedDetailsRows() {
		ArgumentCaptor<Iterable> captor = ArgumentCaptor.forClass(Iterable.class);
		verify(rMNCHBenDetailsRepo).saveAll(captor.capture());
		List<RMNCHMBeneficiarydetail> out = new ArrayList<>();
		((Iterable<RMNCHMBeneficiarydetail>) captor.getValue()).forEach(out::add);
		return out;
	}

	@Test
	void staleCopyFromAnotherTabletKeepsEverySavedColumn() throws Exception {
		savedHouseholdMember();

		service.syncDataToAmrit(staleCopyFrom(OTHER_TABLET), "jwt");

		RMNCHBeneficiaryDetailsRmnch row = savedRmnch();
		assertEquals(HOUSEHOLD, row.getHouseoldId());
		assertEquals("Guest", row.getFamilyHeadRelation());
		assertEquals(21, row.getFamilyHeadRelationPosition());
		assertEquals("Family Head", row.getMobilenoofRelation());
		assertEquals(5, row.getMobilenoofRelationId());
		assertEquals(Boolean.TRUE, row.getIsMarried());
		assertEquals(Timestamp.valueOf("2005-05-01 00:00:00"), row.getDateMarriage());
		assertEquals("Eligible Couple", row.getReproductiveStatus());
		assertEquals(REGISTERED, row.getRegistrationDate());
		assertEquals(CREATED, row.getCreatedDate());
		assertEquals(0, new BigDecimal("19.5004900").compareTo(row.getLatitude()));
		assertEquals("497MF2KT69", row.getDigipin());
		assertEquals(BigInteger.valueOf(9001L), row.getBeneficiaryDetails_RmnchId());
		assertEquals("N", row.getProcessed());
	}

	@Test
	void staleCopyDoesNotTouchNameOrMaritalStatus() throws Exception {
		savedHouseholdMember();

		service.syncDataToAmrit(staleCopyFrom(OTHER_TABLET), "jwt");

		assertTrue(savedDetailsRows().isEmpty());
		assertEquals("Married", savedDetails.getMaritalstatus());
		assertEquals(2, savedDetails.getMaritalstatusId());
	}

	@Test
	void staleCopyStillSavesTheVitalsMeasuredOnThatTablet() throws Exception {
		savedHouseholdMember();
		BenAnthropometryDetail latest = new BenAnthropometryDetail();
		latest.setHeightCm(175.0);
		latest.setWeightKg(40.0);
		when(benAnthropometryRepo.findFirstByBeneficiaryRegIDOrderByCreatedDateDescIdDesc(any())).thenReturn(latest);

		service.syncDataToAmrit(staleCopyFrom(OTHER_TABLET), "jwt");

		ArgumentCaptor<BenAnthropometryDetail> captor = ArgumentCaptor.forClass(BenAnthropometryDetail.class);
		verify(benAnthropometryRepo).save(captor.capture());
		assertEquals(42.0, captor.getValue().getWeightKg());
		assertEquals(175.0, captor.getValue().getHeightCm());
	}

	@Test
	void staleCopyOfNonHHKeepsPlaceOfLivingAndMarriage() throws Exception {
		savedNonHH();

		service.syncDataToAmrit(staleCopyFrom(OTHER_TABLET), "jwt");

		RMNCHBeneficiaryDetailsRmnch row = savedRmnch();
		assertEquals("EDUCATIONAL_INSTITUTION", row.getPlaceOfCurrentLiving());
		assertEquals("ZPHS Narnoor", row.getInstitutionName());
		assertEquals("Self", row.getFamilyHeadRelation());
		assertEquals(Boolean.TRUE, row.getIsMarried());
		assertTrue(savedDetailsRows().isEmpty());
	}

	@Test
	void registrantEditWithHouseholdIsApplied() throws Exception {
		savedHouseholdMember();

		service.syncDataToAmrit(registrantPush("\"houseoldId\":" + HOUSEHOLD + ",",
				"\"familyHeadRelation\":\"Guest\",\"familyHeadRelationPosition\":21,\"isMarried\":false,"
						+ "\"firstName\":\"Corrected\",\"maritalstatus\":\"Unmarried\",\"maritalstatusId\":1,"),
				"jwt");

		RMNCHBeneficiaryDetailsRmnch row = savedRmnch();
		assertEquals(HOUSEHOLD, row.getHouseoldId());
		assertEquals(Boolean.FALSE, row.getIsMarried());
		RMNCHMBeneficiarydetail details = savedDetailsRows().get(0);
		assertEquals("Corrected", details.getFirstName());
		assertEquals("Guest", details.getLastName());
		assertEquals("Unmarried", details.getMaritalstatus());
		assertEquals(1, details.getMaritalstatusId());
	}

	@Test
	void registrantsOwnEditWithoutHouseholdKeepsHouseholdAndAppliesTheEdit() throws Exception {
		// Older app builds (2.2/2.3) cleared the household on an edit from the All Beneficiaries list.
		savedHouseholdMember();

		service.syncDataToAmrit(registrantPush("",
				"\"familyHeadRelation\":\"Guest\",\"familyHeadRelationPosition\":0,\"firstName\":\"Corrected\","),
				"jwt");

		RMNCHBeneficiaryDetailsRmnch row = savedRmnch();
		assertEquals(HOUSEHOLD, row.getHouseoldId());
		assertEquals("Guest", row.getFamilyHeadRelation());
		assertEquals(21, row.getFamilyHeadRelationPosition());
		assertEquals("Corrected", savedDetailsRows().get(0).getFirstName());
	}

	@Test
	void nonHHBeneficiaryAddedToAHouseholdIsApplied() throws Exception {
		savedNonHH();

		service.syncDataToAmrit(registrantPush("\"houseoldId\":" + HOUSEHOLD + ",",
				"\"familyHeadRelation\":\"Son\",\"familyHeadRelationPosition\":3,"), "jwt");

		RMNCHBeneficiaryDetailsRmnch row = savedRmnch();
		assertEquals(HOUSEHOLD, row.getHouseoldId());
		assertEquals("Son", row.getFamilyHeadRelation());
		assertEquals(3, row.getFamilyHeadRelationPosition());
	}

	@Test
	void registrantPushAfterAnEarlierStaleCopyRestoresHouseholdAndKeepsEarliestDates() throws Exception {
		// The other tablet's copy reached the server first and created the row.
		RMNCHBeneficiaryDetailsRmnch first = new RMNCHBeneficiaryDetailsRmnch();
		first.setBeneficiaryDetails_RmnchId(BigInteger.valueOf(9003L));
		first.setFamilyHeadRelation("Other");
		first.setFamilyHeadRelationPosition(0);
		first.setRegistrationDate(Timestamp.valueOf("2026-12-01 09:01:23"));
		first.setCreatedDate(Timestamp.valueOf("2026-12-01 09:01:23"));
		first.setCreatedBy(REGISTRANT);
		when(rMNCHBeneficiaryDetailsRmnchRepo.getByRegID(any())).thenReturn(List.of(first));

		service.syncDataToAmrit(registrantPush("\"houseoldId\":" + HOUSEHOLD + ",",
				"\"familyHeadRelation\":\"Guest\",\"familyHeadRelationPosition\":21,"), "jwt");

		RMNCHBeneficiaryDetailsRmnch row = savedRmnch();
		assertEquals(HOUSEHOLD, row.getHouseoldId());
		assertEquals("Guest", row.getFamilyHeadRelation());
		assertEquals(21, row.getFamilyHeadRelationPosition());
		assertEquals(REGISTERED, row.getRegistrationDate());
		assertEquals(CREATED, row.getCreatedDate());
	}

	@Test
	void emptyNameInAnUpdateDoesNotBlankTheSavedName() throws Exception {
		savedHouseholdMember();

		service.syncDataToAmrit(registrantPush("\"houseoldId\":" + HOUSEHOLD + ",", "\"firstName\":\"\","), "jwt");

		RMNCHMBeneficiarydetail details = savedDetailsRows().get(0);
		assertEquals("Test", details.getFirstName());
		assertEquals("Married", details.getMaritalstatus());
	}

	@Test
	void newBeneficiaryIsSavedAsSent() throws Exception {
		when(rMNCHBeneficiaryDetailsRmnchRepo.getByRegID(any())).thenReturn(List.of());

		service.syncDataToAmrit(registrantPush("\"houseoldId\":" + HOUSEHOLD + ",",
				"\"familyHeadRelation\":\"Guest\",\"familyHeadRelationPosition\":21,"), "jwt");

		RMNCHBeneficiaryDetailsRmnch row = savedRmnch();
		assertEquals(HOUSEHOLD, row.getHouseoldId());
		assertEquals("Guest", row.getFamilyHeadRelation());
		assertNull(row.getBeneficiaryDetails_RmnchId());
	}
}
