package com.iemr.common.identity.service.rmnch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiaryImage;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiarydetail;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiarymapping;
import com.iemr.common.identity.repo.BenDetailRepo;
import com.iemr.common.identity.repo.rmnch.BenAnthropometryRepo;
import com.iemr.common.identity.repo.rmnch.BenPhysicalVitalRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenImageRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBeneficiaryDetailsRmnchRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBornBirthDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHCBACDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHHouseHoldDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHMBenMappingRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHMBenRegIdMapRepo;

/**
 * STOP-895: a photo added or changed while editing a beneficiary on one tablet did not show on the
 * other tablets, because syncDataToAmrit never saved user_image. A new registration's photo goes
 * through TM-API and was always fine.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RmnchDataSyncServiceImplPhotoTest {

	private static final long BEN_ID = 710820390785L;
	private static final BigInteger REG_ID = BigInteger.valueOf(1506300L);
	private static final BigInteger IMAGE_ID = BigInteger.valueOf(5501L);
	private static final long HOUSEHOLD = 1796027185150L;
	private static final String REGISTRANT = "TG-220";
	private static final String OTHER_TABLET = "TG-218";
	private static final String OLD_PHOTO = "b2xkLXBob3Rv";
	private static final String NEW_PHOTO = "bmV3LXBob3Rv";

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
	private RMNCHMBenMappingRepo rMNCHMBenMappingRepo;
	@Mock
	private RMNCHBenImageRepo rMNCHBenImageRepo;
	@Mock
	private BenAnthropometryRepo benAnthropometryRepo;
	@Mock
	private BenPhysicalVitalRepo benPhysicalVitalRepo;
	@Mock
	private BenDetailRepo benDetailRepo;

	@InjectMocks
	private RmnchDataSyncServiceImpl service;

	private RMNCHMBeneficiarymapping mapping;

	@BeforeEach
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void setUp() {
		when(rMNCHMBenRegIdMapRepo.getRegID(any())).thenReturn(REG_ID);
		when(rMNCHBeneficiaryDetailsRmnchRepo.saveAll(any()))
				.thenAnswer(inv -> new ArrayList<>((Collection) inv.getArgument(0)));
		when(rMNCHBenDetailsRepo.saveAll(any())).thenAnswer(inv -> new ArrayList<>((Collection) inv.getArgument(0)));
		when(rMNCHBenDetailsRepo.getByBenRegID(any())).thenReturn(List.of(new RMNCHMBeneficiarydetail()));
		when(rMNCHBenImageRepo.save(any())).thenAnswer(inv -> {
			RMNCHMBeneficiaryImage img = inv.getArgument(0);
			if (img.getBenImageId() == null)
				img.setBenImageId(BigInteger.valueOf(7700L));
			return img;
		});

		RMNCHBeneficiaryDetailsRmnch saved = new RMNCHBeneficiaryDetailsRmnch();
		saved.setBeneficiaryDetails_RmnchId(BigInteger.valueOf(9001L));
		saved.setBenficieryid(BigInteger.valueOf(BEN_ID));
		saved.setBenRegId(REG_ID);
		saved.setHouseoldId(HOUSEHOLD);
		saved.setFamilyHeadRelation("Guest");
		saved.setFamilyHeadRelationPosition(21);
		saved.setCreatedDate(Timestamp.valueOf("2026-11-30 14:34:19"));
		saved.setCreatedBy(REGISTRANT);
		saved.setVanID(461);
		when(rMNCHBeneficiaryDetailsRmnchRepo.getByRegID(any())).thenReturn(List.of(saved));

		mapping = new RMNCHMBeneficiarymapping();
		mapping.setBenRegId(REG_ID);
		mapping.setBenImageId(IMAGE_ID);
		mapping.setVanID(461);
		when(rMNCHMBenMappingRepo.getByBenRegId(REG_ID)).thenReturn(mapping);
	}

	private RMNCHMBeneficiaryImage savedImageRow(String photo) {
		RMNCHMBeneficiaryImage img = new RMNCHMBeneficiaryImage();
		img.setBenImageId(IMAGE_ID);
		img.setId(IMAGE_ID.longValue());
		img.setVanID(461);
		img.setUser_image(photo);
		img.setProcessed("P");
		img.setCreatedBy(REGISTRANT);
		when(rMNCHBenImageRepo.getByIdAndVanID(IMAGE_ID.longValue(), 461)).thenReturn(img);
		return img;
	}

	/** The registrant's edit of a household member, with a photo. */
	private static String editWithPhoto(String photo) {
		return "{\"beneficiaryDetails\":[{\"benficieryid\":" + BEN_ID + ",\"houseoldId\":" + HOUSEHOLD + ","
				+ "\"familyHeadRelation\":\"Guest\",\"familyHeadRelationPosition\":21,"
				+ "\"createdDate\":\"2026-11-30T14:34:19.000Z\",\"createdBy\":\"" + REGISTRANT + "\","
				+ "\"updatedBy\":\"" + REGISTRANT + "\",\"VanID\":461,\"user_image\":\"" + photo + "\","
				+ "\"i_bendemographics\":{\"createdBy\":\"" + REGISTRANT + "\"},\"Processed\":\"U\"}]}";
	}

	/** Another tablet's out-of-date copy (no household) carrying its own photo (STOP-752). */
	private static String staleCopyWithPhoto(String photo) {
		return "{\"beneficiaryDetails\":[{\"benficieryid\":" + BEN_ID + ",\"familyHeadRelation\":\"Other\","
				+ "\"familyHeadRelationPosition\":0,\"isNonHH\":true,"
				+ "\"createdDate\":\"2026-12-01T09:01:23.000Z\",\"createdBy\":\"" + REGISTRANT + "\","
				+ "\"VanID\":461,\"user_image\":\"" + photo + "\","
				+ "\"i_bendemographics\":{\"createdBy\":\"" + OTHER_TABLET + "\"},\"Processed\":\"U\"}]}";
	}

	private RMNCHMBeneficiaryImage imageSaved() {
		ArgumentCaptor<RMNCHMBeneficiaryImage> captor = ArgumentCaptor.forClass(RMNCHMBeneficiaryImage.class);
		verify(rMNCHBenImageRepo).save(captor.capture());
		return captor.getValue();
	}

	@Test
	void editedPhotoReplacesTheSavedOneAndIsQueuedForCentral() throws Exception {
		savedImageRow(OLD_PHOTO);

		service.syncDataToAmrit(editWithPhoto(NEW_PHOTO), "jwt");

		RMNCHMBeneficiaryImage img = imageSaved();
		assertEquals(IMAGE_ID, img.getBenImageId());
		assertEquals(NEW_PHOTO, img.getUser_image());
		assertEquals("N", img.getProcessed());
		assertEquals(REGISTRANT, img.getModifiedBy());
		assertNotNull(img.getLastModDate());
		verify(rMNCHMBenMappingRepo, never()).save(any());
	}

	@Test
	void samePhotoAgainIsNotSavedOrUploadedAgain() throws Exception {
		savedImageRow(NEW_PHOTO);

		service.syncDataToAmrit(editWithPhoto(NEW_PHOTO), "jwt");

		verify(rMNCHBenImageRepo, never()).save(any());
	}

	@Test
	void staleCopyFromAnotherTabletDoesNotBringBackItsPhoto() throws Exception {
		savedImageRow(NEW_PHOTO);

		service.syncDataToAmrit(staleCopyWithPhoto(OLD_PHOTO), "jwt");

		verify(rMNCHBenImageRepo, never()).save(any());
	}

	@Test
	void beneficiaryWithoutAnImageRowGetsOneLinkedInTheMapping() throws Exception {
		mapping.setBenImageId(null);

		service.syncDataToAmrit(editWithPhoto(NEW_PHOTO), "jwt");

		RMNCHMBeneficiaryImage img = imageSaved();
		assertEquals(NEW_PHOTO, img.getUser_image());
		assertEquals("N", img.getProcessed());
		assertEquals(461, img.getVanID());
		assertEquals(REGISTRANT, img.getCreatedBy());
		verify(rMNCHBenImageRepo).updateVanSerialNo(BigInteger.valueOf(7700L));
		assertEquals(BigInteger.valueOf(7700L), mapping.getBenImageId());
		verify(rMNCHMBenMappingRepo).save(mapping);
	}

	@Test
	void editWithoutAPhotoLeavesTheSavedPhotoAlone() throws Exception {
		savedImageRow(OLD_PHOTO);

		service.syncDataToAmrit(editWithPhoto(""), "jwt");

		verify(rMNCHBenImageRepo, never()).save(any());
		verify(rMNCHBenImageRepo, never()).getByIdAndVanID(anyLong(), anyInt());
	}
}
