package com.iemr.common.identity.service.rmnch;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

import com.iemr.common.identity.data.rmnch.RMNCHBeneficiaryDetailsRmnch;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiarydetail;
import com.iemr.common.identity.repo.rmnch.RMNCHBenDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBeneficiaryDetailsRmnchRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBornBirthDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHCBACDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHHouseHoldDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHMBenRegIdMapRepo;

/**
 * STOP-752: a Non-HH beneficiary is registered with place of current living, institution, GPS and
 * mobile-of-relation. A later push of the same beneficiary from a tablet (screening / general
 * examination flow) arrives without that block. The stored values must not be replaced by empty ones.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RmnchDataSyncServiceImplPlaceOfLivingTest {

	private static final long BEN_ID = 467190896311L;
	private static final BigInteger REG_ID = BigInteger.valueOf(1505757L);
	private static final String REGISTRANT = "TG-221";
	private static final Timestamp GPS_TIME = Timestamp.valueOf("2026-11-25 12:59:30");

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

	@InjectMocks
	private RmnchDataSyncServiceImpl service;

	@BeforeEach
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void setUp() {
		when(rMNCHMBenRegIdMapRepo.getRegID(any())).thenReturn(REG_ID);
		when(rMNCHBeneficiaryDetailsRmnchRepo.saveAll(any()))
				.thenAnswer(inv -> new ArrayList<>((Collection) inv.getArgument(0)));
		when(rMNCHBenDetailsRepo.saveAll(any()))
				.thenAnswer(inv -> new ArrayList<>((Collection) inv.getArgument(0)));
	}

	/** What registration saved on the laptop. */
	private void storedBeneficiary() {
		RMNCHBeneficiaryDetailsRmnch rmnch = new RMNCHBeneficiaryDetailsRmnch();
		rmnch.setBeneficiaryDetails_RmnchId(BigInteger.valueOf(6787L));
		rmnch.setBenficieryid(BigInteger.valueOf(BEN_ID));
		rmnch.setPlaceOfCurrentLiving("EDUCATIONAL_INSTITUTION");
		rmnch.setInstitutionName("ZPHS Narnoor");
		rmnch.setDigipin("4P3-K9M-2T7C");
		rmnch.setGpsTimestamp(GPS_TIME);
		rmnch.setLatitude(new BigDecimal("19.4936000"));
		rmnch.setLongitude(new BigDecimal("78.7351000"));
		rmnch.setMobilenoofRelation("Self");
		rmnch.setMobilenoofRelationId(1);
		rmnch.setCreatedDate(Timestamp.valueOf("2026-11-25 12:59:32"));
		rmnch.setCreatedBy(REGISTRANT);
		when(rMNCHBeneficiaryDetailsRmnchRepo.getByRegID(any())).thenReturn(List.of(rmnch));

		RMNCHMBeneficiarydetail details = new RMNCHMBeneficiarydetail();
		details.setPlaceOfCurrentLiving("EDUCATIONAL_INSTITUTION");
		details.setInstitutionName("ZPHS Narnoor");
		when(rMNCHBenDetailsRepo.getByBenRegID(any())).thenReturn(List.of(details));
	}

	/**
	 * The registrant's own push of the same beneficiary; {@code living} is the place block, or empty.
	 * A copy pushed by another tablet is covered by RmnchDataSyncServiceImplStaleCopyTest.
	 */
	private static String push(String living) {
		return "{\"beneficiaryDetails\":[{\"benficieryid\":" + BEN_ID + ",\"firstName\":\"Ravi\"," + living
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
	private RMNCHMBeneficiarydetail savedDetails() {
		ArgumentCaptor<Iterable> captor = ArgumentCaptor.forClass(Iterable.class);
		verify(rMNCHBenDetailsRepo).saveAll(captor.capture());
		List<RMNCHMBeneficiarydetail> out = new ArrayList<>();
		((Iterable<RMNCHMBeneficiarydetail>) captor.getValue()).forEach(out::add);
		assertEquals(1, out.size());
		return out.get(0);
	}

	@Test
	void updateWithoutPlaceBlockKeepsStoredPlaceInRmnch() throws Exception {
		storedBeneficiary();

		service.syncDataToAmrit(push(""), "jwt");

		RMNCHBeneficiaryDetailsRmnch saved = savedRmnch();
		assertEquals("EDUCATIONAL_INSTITUTION", saved.getPlaceOfCurrentLiving());
		assertEquals("ZPHS Narnoor", saved.getInstitutionName());
		assertEquals("4P3-K9M-2T7C", saved.getDigipin());
		assertEquals(GPS_TIME, saved.getGpsTimestamp());
		assertEquals(0, new BigDecimal("19.4936000").compareTo(saved.getLatitude()));
		assertEquals("Self", saved.getMobilenoofRelation());
		assertEquals("Ravi", saved.getFirstName());
	}

	@Test
	void updateWithoutPlaceBlockKeepsStoredPlaceInBeneficiaryDetails() throws Exception {
		storedBeneficiary();

		service.syncDataToAmrit(push(""), "jwt");

		RMNCHMBeneficiarydetail saved = savedDetails();
		assertEquals("EDUCATIONAL_INSTITUTION", saved.getPlaceOfCurrentLiving());
		assertEquals("ZPHS Narnoor", saved.getInstitutionName());
	}

	@Test
	void updateWithEmptyStringsKeepsStoredPlace() throws Exception {
		storedBeneficiary();

		service.syncDataToAmrit(push("\"placeOfCurrentLiving\":\"\",\"institutionName\":\" \","), "jwt");

		assertEquals("EDUCATIONAL_INSTITUTION", savedRmnch().getPlaceOfCurrentLiving());
		assertEquals("ZPHS Narnoor", savedDetails().getInstitutionName());
	}

	@Test
	void updateWithNewPlaceReplacesStoredPlace() throws Exception {
		storedBeneficiary();

		service.syncDataToAmrit(push("\"placeOfCurrentLiving\":\"GOVT_HOSTEL\",\"institutionName\":\"BC Hostel\","),
				"jwt");

		RMNCHBeneficiaryDetailsRmnch rmnch = savedRmnch();
		assertEquals("GOVT_HOSTEL", rmnch.getPlaceOfCurrentLiving());
		assertEquals("BC Hostel", rmnch.getInstitutionName());
		RMNCHMBeneficiarydetail details = savedDetails();
		assertEquals("GOVT_HOSTEL", details.getPlaceOfCurrentLiving());
		assertEquals("BC Hostel", details.getInstitutionName());
	}

	@Test
	void newBeneficiaryWithPlaceIsSavedAsSent() throws Exception {
		service.syncDataToAmrit(push("\"placeOfCurrentLiving\":\"GOVT_HOSTEL\","), "jwt");

		assertEquals("GOVT_HOSTEL", savedRmnch().getPlaceOfCurrentLiving());
	}
}
