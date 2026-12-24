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

import java.math.BigInteger;
import java.sql.Date;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.time.Period;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.*;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.iemr.common.identity.controller.rmnch.RMNCHMobileAppController;
import com.iemr.common.identity.data.rmnch.BenAnthropometryDetail;
import com.iemr.common.identity.data.rmnch.BenHealthIDDetails;
import com.iemr.common.identity.data.rmnch.BenPhysicalVitalDetail;
import com.iemr.common.identity.data.rmnch.GetBenRequestHandler;
import com.iemr.common.identity.data.rmnch.NcdTbHrpData;
import com.iemr.common.identity.data.rmnch.RMNCHBeneficiaryDetailsRmnch;
import com.iemr.common.identity.data.rmnch.RMNCHBornBirthDetails;
import com.iemr.common.identity.data.rmnch.RMNCHCBACdetails;
import com.iemr.common.identity.data.rmnch.RMNCHHouseHoldDetails;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiaryAccount;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiaryImage;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiaryaddress;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiarycontact;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiarydetail;
import com.iemr.common.identity.data.rmnch.RMNCHMBeneficiarymapping;
import com.iemr.common.identity.repo.rmnch.BenAnthropometryRepo;
import com.iemr.common.identity.repo.rmnch.BenPhysicalVitalRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenAccountRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenAddressRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenContactRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBenImageRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBeneficiaryDetailsRmnchRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHBornBirthDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHCBACDetailsRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHHouseHoldDetailsRepo;
import com.iemr.common.identity.repo.rmnch.HouseholdMigrationLogRepo;
import com.iemr.common.identity.data.rmnch.HouseholdMigrationLog;
import com.iemr.common.identity.repo.rmnch.RMNCHMBenMappingRepo;
import com.iemr.common.identity.domain.MBeneficiarydetail;
import com.iemr.common.identity.repo.BenDetailRepo;
import com.iemr.common.identity.repo.rmnch.RMNCHMBenRegIdMapRepo;
import com.iemr.common.identity.utils.config.ConfigProperties;
import com.iemr.common.identity.utils.exception.IEMRException;
import com.iemr.common.identity.utils.http.HttpUtils;
import com.iemr.common.identity.utils.mapper.InputMapper;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

@Service
@Qualifier("rmnchServiceImpl")
public class RmnchDataSyncServiceImpl implements RmnchDataSyncService {

	private Logger logger = LoggerFactory.getLogger(RMNCHMobileAppController.class);
	private ConfigProperties properties;
	@Value("${door-to-door-page-size}")
	private String door_to_door_page_size;

	@Autowired
	private RMNCHBeneficiaryDetailsRmnchRepo rMNCHBeneficiaryDetailsRmnchRepo;
	@Autowired
	private RMNCHBornBirthDetailsRepo rMNCHBornBirthDetailsRepo;
	@Autowired
	private RMNCHCBACDetailsRepo rMNCHCBACDetailsRepo;
	@Autowired
	private RMNCHHouseHoldDetailsRepo rMNCHHouseHoldDetailsRepo;

	// FLW-1250: Migrant In / Migrant Out log (optional so a context without it, or a test, still syncs)
	@Autowired(required = false)
	private HouseholdMigrationLogRepo householdMigrationLogRepo;

	@Autowired
	private RMNCHBenAddressRepo rMNCHBenAddressRepo;
	@Autowired
	private RMNCHMBenMappingRepo rMNCHMBenMappingRepo;
	@Autowired
	private RMNCHBenDetailsRepo rMNCHBenDetailsRepo;
	@Autowired
	private RMNCHBenAccountRepo rMNCHBenAccountRepo;
	@Autowired
	private RMNCHBenImageRepo rMNCHBenImageRepo;
	@Autowired
	private RMNCHBenContactRepo rMNCHBenContactRepo;
	@Autowired
	private RMNCHMBenRegIdMapRepo rMNCHMBenRegIdMapRepo;
	@Autowired
	private BenDetailRepo benDetailRepo;
	@Autowired
	private BenAnthropometryRepo benAnthropometryRepo;
	@Autowired
	private BenPhysicalVitalRepo benPhysicalVitalRepo;

	@Value("${fhir-url}")
	private String fhirUrl;

	// This deployment's van/camp ID. Previously looked up from Redis ("camp:vanID"),
	// written at MMU login and deleted (globally, unscoped) on ANY user's logout — a Redis
	// outage or an unrelated user's logout would silently break sync on this camp. Each
	// camp/van already runs its own dedicated backend instance, so which van this is never
	// actually changes at runtime; reading it from properties removes the Redis dependency
	// entirely. No inline default — every properties file must set this explicitly.
	// Scope: vanID only, parkingPlaceID is not part of this change.
	@Value("${stoptb.van.id}")
	private int configuredVanID;

	// When true, sync fails loudly if camp is not configured instead of silently
	// skipping vanID stamping. No inline default — every properties file must set this
	// explicitly, so a forgotten config fails loudly at startup instead of running fail-open.
	@Value("${stoptb.enforce.vanid}")
	private boolean enforceVanID;

	// STOP-750: Processed is this server's upload status (the van's MMU sync uploads rows that are
	// not 'P' and then marks them 'P'). The tablet sends its own sync status in the same field, e.g.
	// "P" when it re-sends a household it pushed before. Saving that value marks a row the van has
	// not uploaded yet as uploaded, so it never reaches central. Every row received here is new or
	// changed, so it is always saved as pending upload.
	static final String PENDING_UPLOAD = "N";

	@Transactional(propagation = Propagation.REQUIRED, rollbackFor = Exception.class)
	@Override
	public String syncDataToAmrit(String requestOBJ, String authorization) throws Exception {


		Map<String, Object> resultMap = new HashMap<String, Object>();

		ArrayList<Long> beneficiaryDetailsIds = new ArrayList<>();
		ArrayList<Long> bornBirthDeatilsIds = new ArrayList<>();
		ArrayList<Long> cBACDetailsIds = new ArrayList<>();
		ArrayList<Long> houseHoldDetailsIds = new ArrayList<>();

		// Configured van ID for this deployment (see configuredVanID field javadoc above).
		// parkingPlaceID is out of scope for this change — kept null, same as before whenever
		// Redis had no value for it.
		Integer campVanID = configuredVanID > 0 ? configuredVanID : null;
		if (campVanID == null && enforceVanID) {
			throw new Exception(
					"Camp not configured: stoptb.van.id is 0. Set stoptb.van.id in this deployment's properties file.");
		}
		final Integer vanID = campVanID;
		final Integer parkingPlaceID = null;

		try {
			if (requestOBJ != null && !requestOBJ.isEmpty()) {
				JsonObject jsnOBJ = new JsonObject();
				JsonParser jsnParser = new JsonParser();
				JsonElement jsnElmnt = jsnParser.parse(requestOBJ);
				jsnOBJ = jsnElmnt.getAsJsonObject();

				// other tables data saving
				// ben details RMNCH extra fields details
				logger.info("Request object of syncDataToAmrit: "+jsnOBJ);


				BigInteger benRegID = null;

				// AMM-2786: a household, CBAC or birth record can be sent without beneficiaries
				// (e.g. an edit to household-only fields), so each part is saved on its own;
				// only a request with none of them is rejected.
				if (!hasItems(jsnOBJ, "beneficiaryDetails") && !hasItems(jsnOBJ, "houseHoldDetails")
						&& !hasItems(jsnOBJ, "cBACDetails") && !hasItems(jsnOBJ, "bornBirthDeatils"))
					throw new Exception("invalid/empty sync request data.");

				if (hasItems(jsnOBJ, "beneficiaryDetails")) {
					RMNCHBeneficiaryDetailsRmnch[] objArr = InputMapper.gson()
							.fromJson(jsnOBJ.get("beneficiaryDetails"), RMNCHBeneficiaryDetailsRmnch[].class);
					List<RMNCHBeneficiaryDetailsRmnch> benDetailsExtraList = Arrays.asList(objArr);
					List<RMNCHMBeneficiarydetail> benDetailsList = new ArrayList<>();
					if (benDetailsExtraList != null && benDetailsExtraList.size() > 0) {
//						benRegID = rMNCHMBenRegIdMapRepo.getRegID(benDetailsExtraList.get(0).getBenficieryid());
//
//						if (benRegID != null) {

							// Build GPS lookup map from i_bendemographics in raw JSON
							Map<BigInteger, JsonObject> benGpsMap = new HashMap<>();
							// STOP-444 followup fix: also keep the raw top-level object per beneficiary —
							// occupation/community/pinCode live inside i_bendemographics (only ever read
							// for GPS before this fix), and phone number lives in benPhoneMaps[0], neither
							// of which Gson could bind onto RMNCHBeneficiaryDetailsRmnch: the JSON here uses
							// lowercase keys (e.g. "villageid") that don't case-match the Java fields, and
							// i_bendemographics/benPhoneMaps are nested, not flat.
							Map<BigInteger, JsonObject> benRawMap = new HashMap<>();
							// STOP-895: out-of-date copies; their photo is not saved
							Set<BigInteger> staleBenRegIds = new HashSet<>();
							JsonArray benJsonArr = jsnOBJ.getAsJsonArray("beneficiaryDetails");
							for (JsonElement el : benJsonArr) {
								JsonObject benJson = el.getAsJsonObject();
								if (benJson.has("benficieryid") && !benJson.get("benficieryid").isJsonNull()) {
									benRawMap.put(benJson.get("benficieryid").getAsBigInteger(), benJson);
									if (benJson.has("i_bendemographics")
											&& !benJson.get("i_bendemographics").isJsonNull()) {
										benGpsMap.put(benJson.get("benficieryid").getAsBigInteger(),
												benJson.getAsJsonObject("i_bendemographics"));
									}
								}
							}

							for (RMNCHBeneficiaryDetailsRmnch obj : benDetailsExtraList) {
								benRegID = rMNCHMBenRegIdMapRepo.getRegID(obj.getBenficieryid());
								obj.setBenRegId(benRegID);
								// Extract GPS from i_bendemographics
								JsonObject demog = benGpsMap.get(obj.getBenficieryid());
								if (demog != null) {
									if (demog.has("latitude") && !demog.get("latitude").isJsonNull())
										obj.setLatitude(demog.get("latitude").getAsBigDecimal());
									if (demog.has("longitude") && !demog.get("longitude").isJsonNull())
										obj.setLongitude(demog.get("longitude").getAsBigDecimal());
									if (demog.has("digipin") && !demog.get("digipin").isJsonNull())
										obj.setDigipin(demog.get("digipin").getAsString());
									if (demog.has("gpsTimestamp") && !demog.get("gpsTimestamp").isJsonNull())
										obj.setGpsTimestamp(new Timestamp(demog.get("gpsTimestamp").getAsLong()));
									if (demog.has("isGpsUnavailable") && !demog.get("isGpsUnavailable").isJsonNull())
										obj.setIsGpsUnavailable(demog.get("isGpsUnavailable").getAsBoolean());
									if (demog.has("gpsUnavailableReason") && !demog.get("gpsUnavailableReason").isJsonNull())
										obj.setGpsUnavailableReason(demog.get("gpsUnavailableReason").getAsString());
									// STOP-444 followup fix: same source object, previously never read for
									// anything but GPS.
									if (demog.has("occupation") && !demog.get("occupation").isJsonNull())
										obj.setOccupation(demog.get("occupation").getAsString());
									if (demog.has("communityName") && !demog.get("communityName").isJsonNull())
										obj.setCommunity(demog.get("communityName").getAsString());
									if (demog.has("communityID") && !demog.get("communityID").isJsonNull())
										obj.setCommunityId(demog.get("communityID").getAsInt());
									if (demog.has("pinCode") && !demog.get("pinCode").isJsonNull())
										obj.setPinCode(demog.get("pinCode").getAsString());
									if (demog.has("blockID") && !demog.get("blockID").isJsonNull())
										obj.setBlockId(demog.get("blockID").getAsInt());
									// STOP-444 followup fix: economicStatus previously skipped here — turned
									// out i_beneficiarydetails.economicStatus/economicStatusId genuinely exist
									// (confirmed via schema, not just source code — 100% NULL across every row
									// including fresh ones), so this is the correct persisted home after all.
									if (demog.has("economicStatus") && !demog.get("economicStatus").isJsonNull())
										obj.setEconomicStatus(demog.get("economicStatus").getAsString());
									if (demog.has("economicStatusId") && !demog.get("economicStatusId").isJsonNull())
										obj.setEconomicStatusId(demog.get("economicStatusId").getAsInt());
									if (demog.has("residentialArea") && !demog.get("residentialArea").isJsonNull())
										obj.setResidentialArea(demog.get("residentialArea").getAsString());
									if (demog.has("residentialAreaId") && !demog.get("residentialAreaId").isJsonNull())
										obj.setResidentialAreaId(demog.get("residentialAreaId").getAsInt());
								}
								normalizeGps(obj);
								// STOP-444 followup fix: phone number is sent as benPhoneMaps[0].phoneNo, not
								// a flat field — same lowercase-key mismatch problem as village/block below.
								JsonObject benJsonForPhone = benRawMap.get(obj.getBenficieryid());
								if (benJsonForPhone != null && benJsonForPhone.has("benPhoneMaps")
										&& !benJsonForPhone.get("benPhoneMaps").isJsonNull()) {
									JsonArray phoneMaps = benJsonForPhone.getAsJsonArray("benPhoneMaps");
									if (phoneMaps.size() > 0) {
										JsonObject firstPhone = phoneMaps.get(0).getAsJsonObject();
										if (firstPhone.has("phoneNo") && !firstPhone.get("phoneNo").isJsonNull()) {
											obj.setPhoneNo(firstPhone.get("phoneNo").getAsString());
										}
									}
									// STOP-444 followup fix: entity fields are villageId/villageName (camelCase)
									// but the app sends lowercase "villageid"/"villagename" — Gson's default
									// matching is case-sensitive, so these never bound at all. districtid/
									// districtname already happen to case-match and don't need this treatment.
									if (benJsonForPhone.has("villageid") && !benJsonForPhone.get("villageid").isJsonNull())
										obj.setVillageId(benJsonForPhone.get("villageid").getAsInt());
									if (benJsonForPhone.has("villagename") && !benJsonForPhone.get("villagename").isJsonNull())
										obj.setVillageName(benJsonForPhone.get("villagename").getAsString());
								}
								// STOP-752: true when this push is another tablet's out-of-date copy of a
								// beneficiary already saved here; nothing in it may replace saved details.
								boolean staleCopy = false;
								if(!rMNCHBeneficiaryDetailsRmnchRepo
										.getByRegID(benRegID).isEmpty()){
									RMNCHBeneficiaryDetailsRmnch temp = rMNCHBeneficiaryDetailsRmnchRepo
											.getByRegID(benRegID).get(0);
									if (temp != null) {
										obj.setBeneficiaryDetails_RmnchId(temp.getBeneficiaryDetails_RmnchId());
										String pushedBy = demog != null && demog.has("createdBy")
												&& !demog.get("createdBy").isJsonNull() ? demog.get("createdBy").getAsString()
														: null;
										staleCopy = isStaleCopy(obj, temp, pushedBy);
										if (staleCopy) {
											staleBenRegIds.add(benRegID);
											String missing = temp.getHouseoldId() != null ? "household " + temp.getHouseoldId()
													: "place of living";
											keepSavedRow(obj, temp);
											logger.info("Beneficiary sync: ignored out-of-date copy of beneficiaryID {} (benRegID {}) "
													+ "pushed by {} (registered by {}); it was missing {}. Saved details kept, only vitals saved.",
													obj.getBenficieryid(), benRegID, pushedBy, temp.getCreatedBy(), missing);
										} else {
											keepSavedPlaceAndLocation(obj, temp);
											keepSavedGps(obj, temp);
											keepSavedHousehold(obj, temp);
										}
										obj.setRegistrationDate(earliestPlausible(temp.getRegistrationDate(),
												obj.getRegistrationDate()));
										if (isPlausibleDeviceTimestamp(temp.getCreatedDate())) {
											// Already has a good CreatedDate from the first sync — a later
											// re-sync must never move it later. STOP-752: if another tablet's
											// copy arrived first, the registering tablet's earlier date wins.
											obj.setCreatedDate(earliestPlausible(temp.getCreatedDate(), obj.getCreatedDate()));
										} else if (isPlausibleDeviceTimestamp(obj.getCreatedDate())) {
											// Stored value was garbage but this re-sync brought a plausible
											// one from the device — self-heal using it (obj already has it).
										} else {
											obj.setCreatedDate(new Timestamp(System.currentTimeMillis()));
										}
									}
								} else if (!isPlausibleDeviceTimestamp(obj.getCreatedDate())) {
									// Device clock is broken (unset -> 1970 epoch, or set ahead -> future
									// date). We can't recover the true capture time, so fall back to the
									// sync time as the least-wrong value instead of storing garbage.
									obj.setCreatedDate(new Timestamp(System.currentTimeMillis()));
								}
								// else: trust the device-supplied CreatedDate as-is — offline captures
								// legitimately sync well after the actual event, so a later server time
								// would be less accurate than the device's own timestamp.



								if (!staleCopy && obj.getRelatedBeneficiaryIds() != null
										&& obj.getRelatedBeneficiaryIds().length > 0) {
									StringBuffer sb = new StringBuffer();
									int pointer = 0;
									for (Long benID : obj.getRelatedBeneficiaryIds()) {
										if (pointer == (obj.getRelatedBeneficiaryIds().length - 1))
											sb.append(benID.toString());
										else
											sb.append(benID.toString()).append(",");
									}
									obj.setRelatedBeneficiaryIdsDB(sb.toString());
								}
								// Mobile sends VanID=0 as a placeholder (not null) for a fresh record —
								// `== null` alone never catches it, leaving the placeholder in place.
								if ((obj.getVanID() == null || obj.getVanID() == 0) && vanID != null) {
									obj.setVanID(vanID);
									obj.setParkingPlaceID(parkingPlaceID);
								}
								obj.setProcessed(PENDING_UPLOAD);
								if(!rMNCHBenDetailsRepo.getByBenRegID(obj.getBenRegId()).isEmpty()){
									RMNCHMBeneficiarydetail rmnchmBeneficiarydetail =
											rMNCHBenDetailsRepo.getByBenRegID(obj.getBenRegId()).get(0);
									// STOP-752: a stale copy from another tablet must not touch the saved
									// name/DOB/marital status/address; only the ABHA link (additive) is kept.
									if (rmnchmBeneficiarydetail != null && staleCopy) {
										if (obj.getAbhaId() != null && !obj.getAbhaId().isEmpty() && obj.getDob() != null) {
											mapHealthIDToBeneficiary(authorization, obj.getBenRegId().longValue(),
													obj.getBenficieryid().longValue(), obj.getAbhaId(), obj.getCreatedBy(),
													obj.getFirstName(), obj.getLastName(), obj.getDob().toString(),
													obj.getProviderServiceMapID());
										}
									} else if (rmnchmBeneficiarydetail != null) {
										// STOP-752: only replace with a value that was actually sent.
										if (hasText(obj.getFirstName()))
											rmnchmBeneficiarydetail.setFirstName(obj.getFirstName());
										if (hasText(obj.getLastName()))
											rmnchmBeneficiarydetail.setLastName(obj.getLastName());
										if (hasText(obj.getFatherName()))
											rmnchmBeneficiarydetail.setFatherName(obj.getFatherName());
										if (hasText(obj.getMotherName()))
											rmnchmBeneficiarydetail.setMotherName(obj.getMotherName());
										if (obj.getDob() != null)
											rmnchmBeneficiarydetail.setDob(obj.getDob());
										if (hasText(obj.getSpousename()))
											rmnchmBeneficiarydetail.setSpousename(obj.getSpousename());
										if (hasText(obj.getGender()))
											rmnchmBeneficiarydetail.setGender(obj.getGender());
										if (obj.getGenderId() != null)
											rmnchmBeneficiarydetail.setGenderId(obj.getGenderId());
										if (hasText(obj.getMaritalstatus()))
											rmnchmBeneficiarydetail.setMaritalstatus(obj.getMaritalstatus());
										if (obj.getMaritalstatusId() != null)
											rmnchmBeneficiarydetail.setMaritalstatusId(obj.getMaritalstatusId());
										// STOP-752: an update without these fields must not erase the saved values
										if (hasText(obj.getPlaceOfCurrentLiving())) {
											rmnchmBeneficiarydetail.setPlaceOfCurrentLiving(obj.getPlaceOfCurrentLiving());
										}
										if (hasText(obj.getOtherPlaceOfCurrentLiving())) {
											rmnchmBeneficiarydetail.setOtherPlaceOfCurrentLiving(obj.getOtherPlaceOfCurrentLiving());
										}
										if (hasText(obj.getInstitutionName())) {
											rmnchmBeneficiarydetail.setInstitutionName(obj.getInstitutionName());
										}
										// STOP-444 followup fix: these were previously never re-synced on an edit of an
										// existing beneficiary, so any change to them from the app was silently dropped.
										if (obj.getCommunity() != null) {
											rmnchmBeneficiarydetail.setCommunity(obj.getCommunity());
										}
										if (obj.getCommunityId() != null) {
											rmnchmBeneficiarydetail.setCommunityId(obj.getCommunityId());
										}
										if (obj.getOccupation() != null) {
											rmnchmBeneficiarydetail.setOccupation(obj.getOccupation());
										}
										if (obj.getOccupationId() != null) {
											rmnchmBeneficiarydetail.setOccupationId(obj.getOccupationId());
										}
										if (obj.getReligion() != null) {
											rmnchmBeneficiarydetail.setReligion(obj.getReligion());
										}
										if (obj.getReligionID() != null) {
											rmnchmBeneficiarydetail.setReligionID(obj.getReligionID());
										}
										if (obj.getEconomicStatus() != null) {
											rmnchmBeneficiarydetail.setEconomicStatus(obj.getEconomicStatus());
										}
										if (obj.getEconomicStatusId() != null) {
											rmnchmBeneficiarydetail.setEconomicStatusId(obj.getEconomicStatusId());
										}
										// STOP-444 followup fix: residentialArea/residentialAreaId — corrected here
										// from an earlier (wrong) placement on the address entity; confirmed against
										// FLW-API's own RMNCHMBeneficiarydetail, which already declares these fields
										// on this same table.
										if (obj.getResidentialArea() != null) {
											rmnchmBeneficiarydetail.setResidentialArea(obj.getResidentialArea());
										}
										if (obj.getResidentialAreaId() != null) {
											rmnchmBeneficiarydetail.setResidentialAreaId(obj.getResidentialAreaId());
										}
										if(obj.getFamilyId()!=null && !obj.getFamilyId().isEmpty()){
											rmnchmBeneficiarydetail.setFamilyId(obj.getFamilyId());

										}
										benDetailsList.add(rmnchmBeneficiarydetail);
										if (obj.getAbhaId()!=null && !obj.getAbhaId().isEmpty()) {
											mapHealthIDToBeneficiary(authorization,obj.getBenRegId().longValue(),obj.getBenficieryid().longValue(),obj.getAbhaId(),obj.getCreatedBy(),obj.getFirstName(),obj.getLastName(),obj.getDob().toString(),obj.getProviderServiceMapID());

										}

										// STOP-444 followup fix: pinCode/block/district/village/phone live on the
										// address and contact tables, which this sync never touched on edit at all
										// (only ever written at initial creation). Best-effort — only overwrites a
										// field when the app actually sent a non-null value for it.
										try {
											updateAddressAndContactOnEdit(obj);
										} catch (Exception ex) {
											logger.warn("Failed to update address/contact on edit for benRegId: "
													+ obj.getBenRegId() + " - " + ex.getMessage());
										}

									}
								}


							}

							// Keep original list before saveAll — @Transient fields (height/weight/bmi/temperature)
							// are lost in the JPA-managed instances returned by merge()
							List<RMNCHBeneficiaryDetailsRmnch> benDetailsOriginalList = new ArrayList<>(benDetailsExtraList);
							benDetailsExtraList = (ArrayList<RMNCHBeneficiaryDetailsRmnch>) rMNCHBeneficiaryDetailsRmnchRepo
									.saveAll(benDetailsExtraList);
							// The `id`/VanSerialNo field is Gson-collision-prone (see repo javadoc) —
							// force it back to each row's own PK after save.
							benDetailsExtraList.forEach((n) -> rMNCHBeneficiaryDetailsRmnchRepo
									.updateVanSerialNo(n.getBeneficiaryDetails_RmnchId()));

							benDetailsExtraList.forEach((n) -> beneficiaryDetailsIds.add(n.getId()));
							// update beneficiary data in i_beneficiarydetails table
							rMNCHBenDetailsRepo.saveAll(benDetailsList);

							// STOP-895: save the photo sent with an edit
							saveEditedPhotos(benDetailsOriginalList, staleBenRegIds);

							// Write anthropometry (height/weight/bmi/temperature) to db_iemr.t_phy_anthropometry /
							// t_phy_vitals — i_beneficiarydetails_rmnch has no these columns. FLW-API getBeneficiaryData
							// and the nurse exam save read them from there.
							for (RMNCHBeneficiaryDetailsRmnch obj : benDetailsOriginalList) {
								if (obj.getBenRegId() != null && hasAnthropometryData(obj)) {
									writeAnthropometry(obj);
									writeVitals(obj);
								}
							}
					}
				}

				// born birth details
				if (hasItems(jsnOBJ, "bornBirthDeatils")) {
					RMNCHBornBirthDetails[] objArr1 = InputMapper.gson()
							.fromJson(jsnOBJ.get("bornBirthDeatils"), RMNCHBornBirthDetails[].class);
					List<RMNCHBornBirthDetails> bornBirthList = Arrays.asList(objArr1);
					for (RMNCHBornBirthDetails obj : bornBirthList) {
						benRegID = rMNCHMBenRegIdMapRepo.getRegID(obj.getBenficieryid());
						obj.setBenRegId(benRegID);
						if(!rMNCHBornBirthDetailsRepo.getByRegID(benRegID).isEmpty()){
							RMNCHBornBirthDetails temp = rMNCHBornBirthDetailsRepo.getByRegID(benRegID).get(0);
							if (temp != null)
								obj.setBornBirthDeatilsId(temp.getBornBirthDeatilsId());
						}
						if (obj.getVanID() == null && vanID != null) {
							obj.setVanID(vanID);
							obj.setParkingPlaceID(parkingPlaceID);
						}
						obj.setProcessed(PENDING_UPLOAD);
					}
					bornBirthList = (ArrayList<RMNCHBornBirthDetails>) rMNCHBornBirthDetailsRepo
							.saveAll(bornBirthList);
					// success response
					bornBirthList.forEach((n) -> bornBirthDeatilsIds.add(n.getId()));
				}
				// CBAC details
				if (hasItems(jsnOBJ, "cBACDetails")) {
					RMNCHCBACdetails[] objArr2 = InputMapper.gson().fromJson(jsnOBJ.get("cBACDetails"),
							RMNCHCBACdetails[].class);
					List<RMNCHCBACdetails> cbacList = Arrays.asList(objArr2);

					for (RMNCHCBACdetails obj : cbacList) {
						benRegID = rMNCHMBenRegIdMapRepo.getRegID(obj.getBenficieryid());
						obj.setBenRegId(benRegID);
						obj.setConfirmed_hrp("Not checked");
						obj.setConfirmed_ncd("Not checked");
						obj.setConfirmed_tb("Not checked");
						obj.setConfirmed_ncd_diseases("Not checked");
						obj.setDiagnosis_status("pending");
						if(!rMNCHCBACDetailsRepo.getByRegID(benRegID).isEmpty()){
							RMNCHCBACdetails temp = rMNCHCBACDetailsRepo.getByRegID(benRegID).get(0);
							if (temp != null)
								obj.setCBACDetailsid(temp.getCBACDetailsid());
						}
						if (obj.getVanID() == null && vanID != null) {
							obj.setVanID(vanID);
							obj.setParkingPlaceID(parkingPlaceID);
						}
						obj.setProcessed(PENDING_UPLOAD);
					}

					cbacList = (ArrayList<RMNCHCBACdetails>) rMNCHCBACDetailsRepo.saveAll(cbacList);
					// success response
					cbacList.forEach((n) -> cBACDetailsIds.add(n.getId()));
				}
				// house hold details
				if (hasItems(jsnOBJ, "houseHoldDetails")) {
					RMNCHHouseHoldDetails[] objArr3 = InputMapper.gson()
							.fromJson(jsnOBJ.get("houseHoldDetails"), RMNCHHouseHoldDetails[].class);
					List<RMNCHHouseHoldDetails> houseHoldList = Arrays.asList(objArr3);

					// Build gpsTimestamp map (sent as string, needs manual parse)
					Map<Long, Long> hhTimestampMap = new HashMap<>();
					JsonArray hhJsonArr = jsnOBJ.getAsJsonArray("houseHoldDetails");
					for (JsonElement el : hhJsonArr) {
						JsonObject hhJson = el.getAsJsonObject();
						try {
							if (hhJson.has("houseoldId") && !hhJson.get("houseoldId").isJsonNull()
									&& hhJson.has("gpsTimestamp")
									&& !hhJson.get("gpsTimestamp").isJsonNull()) {
								hhTimestampMap.put(
										Long.parseLong(hhJson.get("houseoldId").getAsString()),
										hhJson.get("gpsTimestamp").getAsLong());
							}
						} catch (NumberFormatException ignored) {}
					}

					// FLW-1250: Migrant In / Migrant Out changes, saved with the households
					List<HouseholdMigrationLog> migrationLogs = new ArrayList<>();
					Timestamp syncTime = new Timestamp(System.currentTimeMillis());
					for (RMNCHHouseHoldDetails obj : houseHoldList) {
						// FLW-1250: the stored copy, read before this household overwrites it
						List<RMNCHHouseHoldDetails> storedHousehold = obj.getHouseoldId() == null
								? Collections.emptyList()
								: rMNCHHouseHoldDetailsRepo.getByHouseHoldID(obj.getHouseoldId());
						if(!rMNCHHouseHoldDetailsRepo
								.getByHouseHoldID(obj.getHouseoldId()).isEmpty()){
							RMNCHHouseHoldDetails temp = rMNCHHouseHoldDetailsRepo
									.getByHouseHoldID(obj.getHouseoldId()).get(0);
							if (temp != null)
								obj.setHouseHoldDetailsId(temp.getHouseHoldDetailsId());
							if (hhTimestampMap.containsKey(obj.getHouseoldId()))
								obj.setGpsTimestamp(new Timestamp(hhTimestampMap.get(obj.getHouseoldId())));
						}
						// Set VanID/ParkingPlaceID for both NEW and existing households — this must
						// stay OUTSIDE the "household already exists" block above (it's regressed
						// back inside there twice already via merges), otherwise a brand-new
						// household never gets VanID stamped, breaking van-scoped sync.
						if (obj.getVanID() == null && vanID != null) {
							obj.setVanID(vanID);
							obj.setParkingPlaceID(parkingPlaceID);
						}
						// STOP-750: the tablet re-sends a household with every member push, with its own
						// "P" once it has pushed it before; that must not mark it uploaded on this van.
						obj.setProcessed(PENDING_UPLOAD);
						// FLW-1250: total / migrant rules; a changed status gives a log row
						RMNCHHouseHoldDetails stored = storedHousehold == null || storedHousehold.isEmpty() ? null
								: storedHousehold.get(0);
						long registered = obj.getHouseoldId() == null ? 0
								: rMNCHHouseHoldDetailsRepo.countRegisteredMembers(obj.getHouseoldId());
						HouseholdMigrationLog migrationLog = HouseholdMigration.apply(obj, stored, registered, syncTime);
						if (migrationLog != null)
							migrationLogs.add(migrationLog);
					}
					houseHoldList = (ArrayList<RMNCHHouseHoldDetails>) rMNCHHouseHoldDetailsRepo
							.saveAll(houseHoldList);
					if (householdMigrationLogRepo != null && !migrationLogs.isEmpty())
						householdMigrationLogRepo.saveAll(migrationLogs);
					// The `id`/VanSerialNo field is Gson-collision-prone (see repo javadoc) —
					// force it back to each row's own PK after save.
					houseHoldList.forEach((n) -> rMNCHHouseHoldDetailsRepo
							.updateVanSerialNo(n.getHouseHoldDetailsId()));
					// success response
					houseHoldList.forEach((n) -> houseHoldDetailsIds.add(n.getId()));
				}

			} else
				throw new Exception("invalid/empty sync request data.");
		} catch (

		Exception e) {
			logger.error("Full Exception", e);

			throw new Exception(e); // ✅ original exception wrap karo


		}
		resultMap.put("beneficiaryDetails", beneficiaryDetailsIds);
		resultMap.put("bornBirthDeatils", bornBirthDeatilsIds);
		resultMap.put("cBACDetails", cBACDetailsIds);
		resultMap.put("houseHoldDetails", houseHoldDetailsIds);

		return new Gson().toJson(resultMap);
	}

	/**
	 * Splits a list into sub-lists (batches) of the given size.
	 * Last batch may contain fewer elements.
	 */
	private <T> List<List<T>> partitionList(List<T> list, int batchSize) {
		List<List<T>> batches = new ArrayList<>();
		if (list == null || list.isEmpty()) {
			return batches;
		}
		for (int i = 0; i < list.size(); i += batchSize) {
			batches.add(new ArrayList<>(list.subList(i, Math.min(i + batchSize, list.size()))));
		}
		return batches;
	}

	public String mapHealthIDToBeneficiary(String authorization,
										   Long benRegID,
										   Long beneficiaryID,
										   String abhaId,
										   String createdBy,String firstName,String lastName,String dob,Integer providerServiceMapId) {
      try {
		  RestTemplate restTemplate = new RestTemplate();
		  String formattedDob = dob;

		  try {
			  if (dob != null && dob.contains(" ")) {
				  Timestamp timestamp = Timestamp.valueOf(dob);
				  formattedDob = new SimpleDateFormat("dd-MM-yyyy")
						  .format(timestamp);
			  }
		  } catch (Exception ex) {
			  logger.warn("DOB format conversion failed, sending original DOB : {}", dob);
		  }
		  logger.info("Authorization Token : {}", authorization);

		  Map<String, Object> requestMap = new HashMap<>();

		  requestMap.put("beneficiaryRegID", benRegID);
		  requestMap.put("beneficiaryID", beneficiaryID);
		  requestMap.put("healthIdNumber", abhaId);

		  requestMap.put("createdBy", createdBy);
		  requestMap.put("providerServiceMapId", providerServiceMapId);
		  requestMap.put("isNew", false);

		  // ABHA Profile
		  Map<String, Object> abhaProfile = new HashMap<>();
		  abhaProfile.put("ABHANumber", abhaId);

		  List<String> phrAddress = new ArrayList<>();
		  phrAddress.add(abhaId + "@abdm");

		  abhaProfile.put("phrAddress", phrAddress);
		  abhaProfile.put("firstName", firstName);
		  abhaProfile.put("middleName", "");
		  abhaProfile.put("lastName", lastName);
		  abhaProfile.put("dob", formattedDob);


		  requestMap.put("ABHAProfile", abhaProfile);

		  String requestBody = new Gson().toJson(requestMap);

		  String url = fhirUrl
				  + ConfigProperties.getPropertyByName("mapHealthIDToBeneficiary");

		  logger.info("Calling URL : {}", url);
		  logger.info("Request Body : {}", requestBody);

		  HttpHeaders headers = new HttpHeaders();
		  headers.setContentType(MediaType.APPLICATION_JSON);

		  headers.set("Jwttoken", authorization);

		  HttpEntity<String> entity =
				  new HttpEntity<>(requestBody, headers);

		  ResponseEntity<String> response = restTemplate.exchange(
				  url,
				  HttpMethod.POST,
				  entity,
				  String.class
		  );

		  logger.info("ABHA Mapping Response : {}", response.getBody());

		  return response.getBody();

	  } catch (HttpClientErrorException e) {

		  logger.error("HTTP Error Status : {}", e.getStatusCode());
		  logger.error("HTTP Error Response : {}", e.getResponseBodyAsString(), e);

		  return "HTTP Error : " + e.getStatusCode();

	  } catch (Exception e) {

		  logger.error("Error while saving Health ID Mapping", e);

		  return "Error Save Health Id : " + e.getMessage();
	  }

	}


	@Override
	@Transactional(propagation = Propagation.REQUIRED, rollbackFor = Exception.class)
	public String saveBeneficiaryDetailsAfterRegistration(
			Long beneficiaryID,
			Long beneficiaryRegID,
			String comingRequest) {

		logger.info("Method started. beneficiaryID={}, beneficiaryRegID={}",
				beneficiaryID, beneficiaryRegID);

		try {

			JsonObject requestObj = new Gson().fromJson(comingRequest, JsonObject.class);
			logger.info("Request Parsed Successfully");

			List<RMNCHBeneficiaryDetailsRmnch> list =
					rMNCHBeneficiaryDetailsRmnchRepo.getByRegID(
							BigInteger.valueOf(beneficiaryRegID));

			logger.info("Records found for RegID {} : {}", beneficiaryRegID, list.size());

			RMNCHBeneficiaryDetailsRmnch entity;
			boolean isNew = list.isEmpty();

			if (isNew) {
				entity = new RMNCHBeneficiaryDetailsRmnch();
				logger.info("Creating new RMNCH record");
			} else {
				entity = list.get(0);
				logger.info("Updating existing RMNCH record. ID={}",
						entity.getBeneficiaryDetails_RmnchId());
			}

			String createdBy = getString(requestObj, "createdBy", "system");

			entity.setBenficieryid(BigInteger.valueOf(beneficiaryID));
			entity.setBenRegId(BigInteger.valueOf(beneficiaryRegID));

			if (isNew) {
				entity.setCreatedBy(createdBy);
				entity.setCreatedDate(new Timestamp(System.currentTimeMillis()));
			} else {
				entity.setUpdatedBy(createdBy);
				entity.setUpdatedDate(new Timestamp(System.currentTimeMillis()));
			}

			entity.setVanID(getInt(requestObj, "vanID", null));
			entity.setParkingPlaceID(getInt(requestObj, "parkingPlaceID", null));
			entity.setProviderServiceMapID(getInt(requestObj, "providerServiceMapID", null));
			entity.setGenderId(getInt(requestObj, "genderID", null));

			entity.setReproductiveStatusId(
					getInt(
							requestObj,
							"reproductiveStatusId",
							getInt(requestObj, "maritalStatusID", null)
					)
			);

			entity.setReproductiveStatus(
					getString(requestObj, "reproductiveStatus", null)
			);

			entity.setFirstName(getString(requestObj, "firstName", null));
			entity.setLastName(getString(requestObj, "lastName", null));
			entity.setFatherName(getString(requestObj, "fatherName", null));
			entity.setSpousename(getString(requestObj, "spouseName", null));

			entity.setMaritalstatusId(
					getInt(requestObj, "maritalStatusID", null)
			);

			entity.setMaritalstatus(
					getString(requestObj, "maritalStatusName", null)
			);

			// DOB
			if (requestObj.has("dOB")
					&& !requestObj.get("dOB").isJsonNull()
					&& requestObj.get("dOB").getAsString().trim().length() > 0) {

				try {
					entity.setDob(
							Timestamp.valueOf(
									requestObj.get("dOB")
											.getAsString()
											.replace("T", " ")
											.replace("Z", "")
							)
					);

					logger.info("DOB set successfully");

				} catch (Exception ex) {
					logger.error("Invalid DOB format : {}",
							requestObj.get("dOB").getAsString(), ex);
				}
			}

			logger.info("Before save");

			RMNCHBeneficiaryDetailsRmnch saved =
					rMNCHBeneficiaryDetailsRmnchRepo.save(entity);

			logger.info("After save. Saved ID={}",
					saved.getBeneficiaryDetails_RmnchId());

			logger.info("Saved RMNCH for benRegID={}", beneficiaryRegID);

			return "Saved RMNCH for beneficiaryID: " + beneficiaryID;

		} catch (Exception e) {

			logger.error(
					"Exception occurred in saveBeneficiaryDetailsAfterRegistration",
					e
			);

			return "Error save beneficiary in rmnch : " + e.getMessage();
		}
	}
	private String getString(JsonObject obj, String key, String defaultVal) {
		return (obj.has(key) && !obj.get(key).isJsonNull())
				? obj.get(key).getAsString()
				: defaultVal;
	}

	private Integer getInt(JsonObject obj, String key, Integer defaultVal) {
		return (obj.has(key) && !obj.get(key).isJsonNull())
				? obj.get(key).getAsInt()
				: defaultVal;
	}

	/**
	 * Makes the GPS fields of a push consistent, for new and existing beneficiaries alike:
	 * GPS unavailable -> no coordinates, digipin or timestamp are kept (the app sends 0.0 or
	 * nothing); GPS available -> no unavailable-reason is kept.
	 */
	static void normalizeGps(RMNCHBeneficiaryDetailsRmnch incoming) {
		if (Boolean.TRUE.equals(incoming.getIsGpsUnavailable())) {
			incoming.setLatitude(null);
			incoming.setLongitude(null);
			incoming.setDigipin(null);
			incoming.setGpsTimestamp(null);
		} else {
			incoming.setGpsUnavailableReason(null);
		}
	}

	/**
	 * GPS state of an update to an existing beneficiary; runs after {@link #normalizeGps}. The
	 * update overwrites the whole row, and the app sends isGpsUnavailable=false by default, so:
	 * <ul>
	 * <li>GPS unavailable: coordinates stay cleared; a blank reason keeps the stored one.</li>
	 * <li>Coordinates sent: GPS available, reason stays cleared; an empty digipin or timestamp
	 * keeps the stored one.</li>
	 * <li>Neither: the push carries no location; the stored flag, reason and coordinates are kept,
	 * and a digipin or timestamp is kept only where the push leaves it empty.</li>
	 * </ul>
	 */
	static void keepSavedGps(RMNCHBeneficiaryDetailsRmnch incoming, RMNCHBeneficiaryDetailsRmnch saved) {
		if (Boolean.TRUE.equals(incoming.getIsGpsUnavailable())) {
			if (!hasText(incoming.getGpsUnavailableReason()) && Boolean.TRUE.equals(saved.getIsGpsUnavailable()))
				incoming.setGpsUnavailableReason(saved.getGpsUnavailableReason());
			return;
		}
		if (hasCoordinate(incoming.getLatitude()) || hasCoordinate(incoming.getLongitude())) {
			if (!hasText(incoming.getDigipin()))
				incoming.setDigipin(saved.getDigipin());
			if (incoming.getGpsTimestamp() == null)
				incoming.setGpsTimestamp(saved.getGpsTimestamp());
			return;
		}
		incoming.setIsGpsUnavailable(saved.getIsGpsUnavailable());
		incoming.setGpsUnavailableReason(saved.getGpsUnavailableReason());
		incoming.setLatitude(saved.getLatitude());
		incoming.setLongitude(saved.getLongitude());
		if (!hasText(incoming.getDigipin()))
			incoming.setDigipin(saved.getDigipin());
		if (incoming.getGpsTimestamp() == null)
			incoming.setGpsTimestamp(saved.getGpsTimestamp());
	}

	/**
	 * A device-supplied CreatedDate is trustworthy only if it is non-null,
	 * not the classic unset-clock epoch default, and not after the current
	 * server time (an offline capture can only have happened before the sync
	 * request that reports it, so a future date means the device's clock is
	 * wrong, not that the record is legitimately from the future).
	 */
	private boolean isPlausibleDeviceTimestamp(Timestamp createdDate) {
		if (createdDate == null) {
			return false;
		}
		long epochDayZero = 24L * 60 * 60 * 1000; // guard band around 1970-01-01 for epoch defaults
		long now = System.currentTimeMillis();
		return createdDate.getTime() > epochDayZero && createdDate.getTime() <= now;
	}

	private static boolean hasText(String value) {
		return value != null && !value.isBlank();
	}

	/**
	 * STOP-895: a photo added or changed while editing a beneficiary was never saved, so other
	 * tablets kept showing the old one. user_image is @Transient, so it is read from the list
	 * kept before saveAll. Out-of-date copies from another tablet (STOP-752) are skipped.
	 */
	private void saveEditedPhotos(List<RMNCHBeneficiaryDetailsRmnch> received, Set<BigInteger> staleBenRegIds) {
		for (RMNCHBeneficiaryDetailsRmnch obj : received) {
			if (obj.getBenRegId() != null && hasText(obj.getUser_image())
					&& !staleBenRegIds.contains(obj.getBenRegId())) {
				saveBeneficiaryImage(obj);
			}
		}
	}

	/**
	 * STOP-895: saves the photo sent with a beneficiary edit into i_beneficiaryimage. Updates the
	 * beneficiary's image row, or creates one and links it in the mapping when there is none.
	 * The row is saved as pending upload so the van's MMU sync sends it to central (STOP-750).
	 */
	private void saveBeneficiaryImage(RMNCHBeneficiaryDetailsRmnch obj) {
		RMNCHMBeneficiarymapping mapping = rMNCHMBenMappingRepo.getByBenRegId(obj.getBenRegId());
		if (mapping == null) {
			logger.warn("Beneficiary sync: photo not saved, no mapping for benRegID {}", obj.getBenRegId());
			return;
		}
		String user = hasText(obj.getUpdatedBy()) ? obj.getUpdatedBy() : obj.getCreatedBy();
		Timestamp now = new Timestamp(System.currentTimeMillis());

		RMNCHMBeneficiaryImage image = null;
		if (mapping.getBenImageId() != null && mapping.getVanID() != null) {
			image = rMNCHBenImageRepo.getByIdAndVanID(mapping.getBenImageId().longValue(),
					mapping.getVanID());
		}
		boolean isNew = image == null;
		if (isNew) {
			image = new RMNCHMBeneficiaryImage();
			image.setCreatedBy(user);
			image.setCreatedDate(now);
			image.setVanID(mapping.getVanID());
			image.setParkingPlaceID(mapping.getParkingPlaceID());
		} else if (obj.getUser_image().equals(image.getUser_image())) {
			return; // same photo as saved: nothing changed, nothing to upload
		}
		image.setUser_image(obj.getUser_image());
		image.setModifiedBy(user);
		image.setLastModDate(now);
		image.setProcessed(PENDING_UPLOAD);
		image = rMNCHBenImageRepo.save(image);

		if (isNew) {
			// FLW getBeneficiaryData and the MMU sync find the row by VanSerialNo
			rMNCHBenImageRepo.updateVanSerialNo(image.getBenImageId());
			mapping.setBenImageId(image.getBenImageId());
			rMNCHMBenMappingRepo.save(mapping);
		}
	}

	private static boolean hasCoordinate(java.math.BigDecimal value) {
		return value != null && value.signum() != 0;
	}

	/**
	 * STOP-752: a tablet can re-send an existing beneficiary without its place-of-living and
	 * location block (place, other place, institution, GPS, mobile-of-relation). Saving that
	 * payload as-is replaced the stored values with empty ones. Keep the stored value for any
	 * of these fields the incoming record leaves empty; a value that is sent still wins.
	 */
	void keepSavedPlaceAndLocation(RMNCHBeneficiaryDetailsRmnch incoming, RMNCHBeneficiaryDetailsRmnch saved) {
		if (!hasText(incoming.getPlaceOfCurrentLiving()))
			incoming.setPlaceOfCurrentLiving(saved.getPlaceOfCurrentLiving());
		if (!hasText(incoming.getOtherPlaceOfCurrentLiving()))
			incoming.setOtherPlaceOfCurrentLiving(saved.getOtherPlaceOfCurrentLiving());
		if (!hasText(incoming.getInstitutionName()))
			incoming.setInstitutionName(saved.getInstitutionName());
		// GPS fields (lat/long, digipin, timestamp, unavailable flag/reason): see keepSavedGps.
		if (!hasText(incoming.getMobilenoofRelation())) {
			incoming.setMobilenoofRelation(saved.getMobilenoofRelation());
			if (incoming.getMobilenoofRelationId() == null || incoming.getMobilenoofRelationId() == 0)
				incoming.setMobilenoofRelationId(saved.getMobilenoofRelationId());
		}
	}

	/**
	 * STOP-752: a tablet can hold a copy of a beneficiary pulled before the registering tablet's
	 * full push arrived (no household, relation "Other", position 0, no place of living). When it
	 * later saves TB screening or vitals it re-sends that whole copy. The app never clears a saved
	 * household or place of living on an edit (2.3.1+), so a push that lacks them while the saved
	 * row has them is such a copy, unless it was sent by the user who registered the beneficiary
	 * (older app builds cleared them on the registrant's own edits).
	 */
	boolean isStaleCopy(RMNCHBeneficiaryDetailsRmnch incoming, RMNCHBeneficiaryDetailsRmnch saved, String pushedBy) {
		boolean householdMissing = saved.getHouseoldId() != null && incoming.getHouseoldId() == null;
		boolean placeMissing = saved.getHouseoldId() == null && incoming.getHouseoldId() == null
				&& hasText(saved.getPlaceOfCurrentLiving()) && !hasText(incoming.getPlaceOfCurrentLiving());
		if (!householdMissing && !placeMissing)
			return false;
		boolean registrantsOwnEdit = hasText(pushedBy) && pushedBy.trim().equalsIgnoreCase(saved.getCreatedBy());
		return !registrantsOwnEdit;
	}

	/**
	 * STOP-752: the registrant's own edit from an older app build arrives without the household
	 * link; keep the link and the relation to the head instead of turning the member into Non-HH.
	 */
	void keepSavedHousehold(RMNCHBeneficiaryDetailsRmnch incoming, RMNCHBeneficiaryDetailsRmnch saved) {
		if (incoming.getHouseoldId() != null || saved.getHouseoldId() == null)
			return;
		incoming.setHouseoldId(saved.getHouseoldId());
		boolean incomingRelationIsDefault = !hasText(incoming.getFamilyHeadRelation())
				|| "Other".equalsIgnoreCase(incoming.getFamilyHeadRelation().trim());
		if (incomingRelationIsDefault && hasText(saved.getFamilyHeadRelation()))
			incoming.setFamilyHeadRelation(saved.getFamilyHeadRelation());
		if (incoming.getFamilyHeadRelationPosition() == null || incoming.getFamilyHeadRelationPosition() == 0)
			incoming.setFamilyHeadRelationPosition(saved.getFamilyHeadRelationPosition());
	}

	/**
	 * STOP-752: replace every stored column of a stale copy with the saved value, so saving it
	 * changes nothing. Non-stored fields (vitals, name, address, ...) stay as sent: vitals are
	 * written to t_phy_anthropometry / t_phy_vitals, and the rest is not applied for a stale copy.
	 */
	void keepSavedRow(RMNCHBeneficiaryDetailsRmnch incoming, RMNCHBeneficiaryDetailsRmnch saved) {
		for (java.lang.reflect.Field field : RMNCHBeneficiaryDetailsRmnch.class.getDeclaredFields()) {
			if (java.lang.reflect.Modifier.isStatic(field.getModifiers())
					|| field.isAnnotationPresent(jakarta.persistence.Transient.class))
				continue;
			try {
				field.setAccessible(true);
				field.set(incoming, field.get(saved));
			} catch (IllegalAccessException e) {
				throw new IllegalStateException("Cannot copy saved value of " + field.getName(), e);
			}
		}
	}

	/** The earlier of two dates, ignoring one that is not a plausible device date. */
	private Timestamp earliestPlausible(Timestamp saved, Timestamp incoming) {
		boolean savedOk = isPlausibleDeviceTimestamp(saved);
		boolean incomingOk = isPlausibleDeviceTimestamp(incoming);
		if (savedOk && incomingOk)
			return saved.before(incoming) ? saved : incoming;
		if (savedOk)
			return saved;
		if (incomingOk)
			return incoming;
		return saved != null ? saved : incoming;
	}

	// STOP-444 followup fix: address (pinCode/block/district/village) and phone number
	// live on i_beneficiaryaddress / i_beneficiarycontacts, which the edit-sync path never
	// wrote to at all before this — only the initial create path (createIdentity) ever
	// touched them. Best-effort: resolves the beneficiary's address/contact rows via
	// i_beneficiarymapping and updates only the fields the app actually sent a value for,
	// so an edit that only changes name/occupation doesn't blank out address fields the
	// app didn't include in that particular payload.
	private void updateAddressAndContactOnEdit(RMNCHBeneficiaryDetailsRmnch obj) {
		if (obj.getBenRegId() == null || obj.getVanID() == null) {
			return;
		}
		RMNCHMBeneficiarymapping mapping = rMNCHMBenMappingRepo.getByBenRegId(obj.getBenRegId());
		if (mapping == null) {
			return;
		}
		int vanID = obj.getVanID();

		if (mapping.getBenAddressId() != null) {
			RMNCHMBeneficiaryaddress address = rMNCHBenAddressRepo.getByIdAndVanID(mapping.getBenAddressId(), vanID);
			if (address != null) {
				boolean changed = false;
				if (obj.getPinCode() != null) {
					address.setPermPinCode(obj.getPinCode());
					changed = true;
				}
				if (obj.getBlockId() != null) {
					address.setPermSubDistrictId(obj.getBlockId());
					changed = true;
				}
				// No block NAME source verified in the real edit payload — demog only carries
				// blockID (a number). facilitySelection is a real, correctly-bound column and is
				// used as the block name elsewhere in this codebase for the same reason (see
				// BenRepo.kt on the mobile side), so it's the one confirmed-correct source here.
				if (obj.getFacilitySelection() != null) {
					address.setPermSubDistrict(obj.getFacilitySelection());
					changed = true;
				}
				if (obj.getDistrictid() != null) {
					address.setDistrictidPerm(obj.getDistrictid());
					changed = true;
				}
				if (obj.getDistrictname() != null) {
					address.setDistrictnamePerm(obj.getDistrictname());
					changed = true;
				}
				if (obj.getVillageId() != null) {
					address.setVillageidPerm(obj.getVillageId());
					changed = true;
				}
				if (obj.getVillageName() != null) {
					address.setVillagenamePerm(obj.getVillageName());
					changed = true;
				}
				// zoneID / servicePointID / servicePointName dropped from this fix — no confirmed
				// source key for these in a real captured edit payload, and guessing a wrong Gson
				// binding here would look fixed while silently still doing nothing.
				if (changed) {
					rMNCHBenAddressRepo.save(address);
				}
			}
		}

		if (mapping.getBenContactsId() != null && obj.getPhoneNo() != null) {
			RMNCHMBeneficiarycontact contact = rMNCHBenContactRepo.getByIdAndVanID(mapping.getBenContactsId(), vanID);
			if (contact != null) {
				contact.setPreferredPhoneNum(obj.getPhoneNo());
				rMNCHBenContactRepo.save(contact);
			}
		}
	}

	/** True when the request has the key as a non-empty JSON array. */
	static boolean hasItems(JsonObject jsnOBJ, String key) {
		return jsnOBJ != null && jsnOBJ.has(key) && jsnOBJ.get(key).isJsonArray()
				&& jsnOBJ.getAsJsonArray(key).size() > 0;
	}

	private boolean hasAnthropometryData(RMNCHBeneficiaryDetailsRmnch obj) {
		return obj.getHeight() != null || obj.getWeight() != null
				|| obj.getBmi() != null || obj.getTemperature() != null;
	}

	// Inserts a new t_phy_anthropometry row only when height/weight/bmi changed vs the latest row,
	// carrying forward any value the app didn't send — from the latest row, or from otherFields for
	// beneficiaries whose values were stored there before this table was written. Not tied to a visit —
	// BenVisitID/VisitCode are nullable, and FLW-API reads latest by BeneficiaryRegID.
	// Not wrapped in try/catch: these tables are now the only store for these values, and a failed save
	// marks the sync transaction rollback-only anyway, so let the sync fail and the app retry.
	private void writeAnthropometry(RMNCHBeneficiaryDetailsRmnch obj) {
		if (obj.getHeight() == null && obj.getWeight() == null && obj.getBmi() == null)
			return;
		Long benRegID = obj.getBenRegId().longValue();
		if (obj.getCreatedBy() == null) {
			logger.warn("Skipping t_phy_anthropometry write, createdBy missing for benRegId: " + benRegID);
			return;
		}
		BenAnthropometryDetail latest = benAnthropometryRepo
				.findFirstByBeneficiaryRegIDOrderByCreatedDateDescIdDesc(benRegID);
		JsonObject legacy = latest == null ? getLegacyAnthropometry(obj.getBenRegId()) : new JsonObject();
		Double height = obj.getHeight() != null ? obj.getHeight()
				: (latest != null ? latest.getHeightCm() : getDouble(legacy, "height"));
		Double weight = obj.getWeight() != null ? obj.getWeight()
				: (latest != null ? latest.getWeightKg() : getDouble(legacy, "weight"));
		Double bmi = obj.getBmi() != null ? obj.getBmi() : (latest != null ? latest.getBmi() : getDouble(legacy, "bmi"));
		if (latest != null && sameValue(latest.getHeightCm(), height) && sameValue(latest.getWeightKg(), weight)
				&& sameValue(latest.getBmi(), bmi))
			return;

		BenAnthropometryDetail a = new BenAnthropometryDetail();
		a.setBeneficiaryRegID(benRegID);
		a.setProviderServiceMapID(obj.getProviderServiceMapID());
		a.setCreatedBy(obj.getCreatedBy());
		a.setVanID(obj.getVanID());
		a.setParkingPlaceID(obj.getParkingPlaceID());
		a.setHeightCm(height);
		a.setWeightKg(weight);
		a.setBmi(bmi);
		a = benAnthropometryRepo.save(a);
		benAnthropometryRepo.updateVanSerialNo(a.getId());
	}

	// Inserts a new t_phy_vitals row only when temperature changed vs the latest recorded temperature.
	// Pulse/BP/glucose aren't part of registration, so they stay null here.
	private void writeVitals(RMNCHBeneficiaryDetailsRmnch obj) {
		if (obj.getTemperature() == null)
			return;
		Long benRegID = obj.getBenRegId().longValue();
		if (obj.getCreatedBy() == null) {
			logger.warn("Skipping t_phy_vitals write, createdBy missing for benRegId: " + benRegID);
			return;
		}
		BenPhysicalVitalDetail latest = benPhysicalVitalRepo
				.findFirstByBeneficiaryRegIDAndTemperatureIsNotNullOrderByCreatedDateDescIdDesc(benRegID);
		if (latest != null && sameValue(latest.getTemperature(), obj.getTemperature()))
			return;

		BenPhysicalVitalDetail v = new BenPhysicalVitalDetail();
		v.setBeneficiaryRegID(benRegID);
		v.setProviderServiceMapID(obj.getProviderServiceMapID());
		v.setCreatedBy(obj.getCreatedBy());
		v.setVanID(obj.getVanID());
		v.setParkingPlaceID(obj.getParkingPlaceID());
		v.setTemperature(obj.getTemperature());
		v = benPhysicalVitalRepo.save(v);
		benPhysicalVitalRepo.updateVanSerialNo(v.getId());
	}

	// Columns are DECIMAL(5,2), so compare at that precision.
	private boolean sameValue(Double stored, Double incoming) {
		if (stored == null || incoming == null)
			return stored == incoming;
		return Math.round(stored * 100) == Math.round(incoming * 100);
	}

	private JsonObject getLegacyAnthropometry(BigInteger benRegID) {
		try {
			MBeneficiarydetail benDetail = benDetailRepo.findByBenRegId(benRegID);
			if (benDetail != null && benDetail.getOtherFields() != null && !benDetail.getOtherFields().isBlank())
				return new JsonParser().parse(benDetail.getOtherFields()).getAsJsonObject();
		} catch (Exception ex) {
			logger.warn("Cannot read otherFields for benRegId: " + benRegID + " - " + ex.getMessage());
		}
		return new JsonObject();
	}

	private Double getDouble(JsonObject json, String key) {
		try {
			return json.has(key) && !json.get(key).isJsonNull() ? json.get(key).getAsDouble() : null;
		} catch (Exception ex) {
			return null;
		}
	}

	@Override
	public String getBenData(String requestOBJ, String authorisation) throws Exception {
		String outputResponse = null;
		int totalPage = 0;

		try {
			GetBenRequestHandler request = InputMapper.gson().fromJson(requestOBJ, GetBenRequestHandler.class);
			if (request != null && request.getVillageID() != null) {
				List<RMNCHMBeneficiaryaddress> resultSet;
				Integer pageSize = Integer.valueOf(door_to_door_page_size);
				if (request.getPageNo() != null) {
					PageRequest pr = PageRequest.of(request.getPageNo(), pageSize);
					if (request.getFromDate() != null && request.getToDate() != null) {
						Page<RMNCHMBeneficiaryaddress> p = rMNCHBenAddressRepo.getBenDataFilteredWithDateRange(
								request.getVillageID(), request.getFromDate(), request.getToDate(), pr);
						resultSet = p.getContent();
						totalPage = p.getTotalPages();
					} else {
						Page<RMNCHMBeneficiaryaddress> p = rMNCHBenAddressRepo.getBenData(request.getVillageID(), pr);
						resultSet = p.getContent();
						totalPage = p.getTotalPages();
					}
					if (resultSet != null && resultSet.size() > 0) {
						outputResponse = getMappingsForAddressIDs(resultSet, totalPage, authorisation);
					}
				} else {
					// page no not invalid
					throw new Exception("Invalid page no");
				}
			} else {
				// missing village details : village ID
				throw new Exception("Invalid/missing village details");
			}
		} catch (Exception e) {
			throw new Exception(e.getMessage());
		}

		return outputResponse;
	}

	@Override
	public String getBenDataByAsha(String requestOBJ, String authorisation) throws Exception {
		String outputResponse = null;
		int totalPage = 0;

		try {
			GetBenRequestHandler request = InputMapper.gson().fromJson(requestOBJ, GetBenRequestHandler.class);
			if (request != null && request.getAshaId() != null) {
				List<RMNCHMBeneficiaryaddress> resultSet;
				Integer pageSize = Integer.valueOf(door_to_door_page_size);
				if (request.getPageNo() != null) {
					String userName = rMNCHBenAddressRepo.getUserNameForAsha(request.getAshaId());
					if (userName == null || userName.isEmpty())
						throw new Exception("Asha details not found, please contact administrator");

					request.setUserName(userName);

					PageRequest pr = PageRequest.of(request.getPageNo(), pageSize);
					if (request.getFromDate() != null && request.getToDate() != null) {
						Page<RMNCHMBeneficiaryaddress> p = rMNCHBenAddressRepo.getBenDataByAshaFilteredWithDateRange(
								request.getUserName(), request.getFromDate(), request.getToDate(), pr);
						resultSet = p.getContent();
						totalPage = p.getTotalPages();
					} else {
						Page<RMNCHMBeneficiaryaddress> p = rMNCHBenAddressRepo.getBenDataByAsha(request.getUserName(),
								pr);
						resultSet = p.getContent();
						totalPage = p.getTotalPages();
					}
					if (resultSet != null && resultSet.size() > 0) {
						outputResponse = getMappingsForAddressIDs(resultSet, totalPage, authorisation);
					}
				} else {
					// page no not invalid
					throw new Exception("Invalid page no");
				}
			} else
				throw new Exception("Invalid/missing village details");

		} catch (Exception e) {
			throw new Exception(e.getMessage());
		}

		return outputResponse;
	}

	private String getMappingsForAddressIDs(List<RMNCHMBeneficiaryaddress> addressList, int totalPage,
			String authorisation) {
		RMNCHHouseHoldDetails benHouseHoldRMNCHROBJ;
		RMNCHBeneficiaryDetailsRmnch benDetailsRMNCHOBJ;
		RMNCHBornBirthDetails benBotnBirthRMNCHROBJ;
		RMNCHCBACdetails benCABCRMNCHROBJ;

		RMNCHMBeneficiarydetail benDetailsOBJ;
		RMNCHMBeneficiaryAccount benAccountOBJ;
		RMNCHMBeneficiaryImage benImageOBJ;
		RMNCHMBeneficiaryaddress benAddressOBJ;
		RMNCHMBeneficiarycontact benContactOBJ;

		Map<String, Object> resultMap;
		ArrayList<Map<String, Object>> resultList = new ArrayList<>();

		for (RMNCHMBeneficiaryaddress a : addressList) {
			// exception by-passing
			try {
				RMNCHMBeneficiarymapping m = rMNCHMBenMappingRepo.getByAddressIDAndVanID(a.getId(), a.getVanID());
				if (m != null) {
					benHouseHoldRMNCHROBJ = new RMNCHHouseHoldDetails();
					benDetailsRMNCHOBJ = new RMNCHBeneficiaryDetailsRmnch();
					benBotnBirthRMNCHROBJ = new RMNCHBornBirthDetails();
					benCABCRMNCHROBJ = new RMNCHCBACdetails();

					benDetailsOBJ = new RMNCHMBeneficiarydetail();
					benAccountOBJ = new RMNCHMBeneficiaryAccount();
					benImageOBJ = new RMNCHMBeneficiaryImage();
					benAddressOBJ = new RMNCHMBeneficiaryaddress();
					benContactOBJ = new RMNCHMBeneficiarycontact();

					if (m.getBenDetailsId() != null) {
						benDetailsOBJ = rMNCHBenDetailsRepo.getByIdAndVanID(m.getBenDetailsId(), a.getVanID());
					}
					if (m.getBenAccountID() != null) {
						benAccountOBJ = rMNCHBenAccountRepo.getByIdAndVanID(m.getBenAccountID(), a.getVanID());
					}
					if (m.getBenImageId() != null) {
						benImageOBJ = rMNCHBenImageRepo.getByIdAndVanID(m.getBenImageId().longValue(), a.getVanID());
					}
					if (m.getBenAddressId() != null) {
						benAddressOBJ = rMNCHBenAddressRepo.getByIdAndVanID(m.getBenAddressId(), a.getVanID());
					}
					if (m.getBenContactsId() != null) {
						benContactOBJ = rMNCHBenContactRepo.getByIdAndVanID(m.getBenContactsId(), a.getVanID());
					}

					BigInteger benID = null;
					if (m.getBenRegId() != null)
						benID = rMNCHMBenRegIdMapRepo.getBenIdFromRegID(m.getBenRegId().longValue());

					if (m.getBenRegId() != null) {
						if(!rMNCHBeneficiaryDetailsRmnchRepo
								.getByRegID(m.getBenRegId()).isEmpty()){
							benDetailsRMNCHOBJ = rMNCHBeneficiaryDetailsRmnchRepo
									.getByRegID(m.getBenRegId()).get(0);
						}
                         if(!rMNCHBornBirthDetailsRepo.getByRegID(m.getBenRegId()).isEmpty()){
							 benBotnBirthRMNCHROBJ = rMNCHBornBirthDetailsRepo.getByRegID(m.getBenRegId()).get(0);

						 }
						 if(! rMNCHCBACDetailsRepo.getByRegID(m.getBenRegId()).isEmpty()){
							 benCABCRMNCHROBJ = rMNCHCBACDetailsRepo.getByRegID(m.getBenRegId()).get(0);

						 }

						// 20-09-2021,start
						NcdTbHrpData res = getHRP_NCD_TB_SuspectedStatus(m.getBenRegId().longValue(), authorisation,
								benDetailsOBJ);
						if (res != null && benCABCRMNCHROBJ != null) {
							if (res.getConfirmed_hrp() != null)
								benCABCRMNCHROBJ.setConfirmed_hrp(res.getConfirmed_hrp());
							if (res.getConfirmed_ncd() != null)
								benCABCRMNCHROBJ.setConfirmed_ncd(res.getConfirmed_ncd());
							if (res.getConfirmed_tb() != null)
								benCABCRMNCHROBJ.setConfirmed_tb(res.getConfirmed_tb());
							if (res.getConfirmed_ncd_diseases() != null)
								benCABCRMNCHROBJ.setConfirmed_ncd_diseases(res.getConfirmed_ncd_diseases());
							if (res.getDiagnosis_status() != null)
								benCABCRMNCHROBJ.setDiagnosis_status(res.getDiagnosis_status());
							benCABCRMNCHROBJ = rMNCHCBACDetailsRepo.save(benCABCRMNCHROBJ);

						}

						// 20-09-2021,end
						if (benDetailsRMNCHOBJ != null && benDetailsRMNCHOBJ.getHouseoldId() != null)
							if(!rMNCHHouseHoldDetailsRepo
									.getByHouseHoldID(benDetailsRMNCHOBJ.getHouseoldId()).isEmpty()){
								benHouseHoldRMNCHROBJ = rMNCHHouseHoldDetailsRepo
										.getByHouseHoldID(benDetailsRMNCHOBJ.getHouseoldId()).get(0);
							}


					}
					if (benDetailsRMNCHOBJ == null)
						benDetailsRMNCHOBJ = new RMNCHBeneficiaryDetailsRmnch();

					// new mapping 30-06-2021
					if (benDetailsOBJ.getMotherName() != null)
						benDetailsRMNCHOBJ.setMotherName(benDetailsOBJ.getMotherName());
					if (benDetailsOBJ.getLiteracyStatus() != null)
						benDetailsRMNCHOBJ.setLiteracyStatus(benDetailsOBJ.getLiteracyStatus());

					// bank
					if (benAccountOBJ.getNameOfBank() != null)
						benDetailsRMNCHOBJ.setNameOfBank(benAccountOBJ.getNameOfBank());
					if (benAccountOBJ.getBranchName() != null)
						benDetailsRMNCHOBJ.setBranchName(benAccountOBJ.getBranchName());
					if (benAccountOBJ.getIfscCode() != null)
						benDetailsRMNCHOBJ.setIfscCode(benAccountOBJ.getIfscCode());
					if (benAccountOBJ.getBankAccount() != null)
						benDetailsRMNCHOBJ.setBankAccount(benAccountOBJ.getBankAccount());

					// location
					if (benAddressOBJ.getCountyid() != null)
						benDetailsRMNCHOBJ.setCountryId(benAddressOBJ.getCountyid());
					if (benAddressOBJ.getPermCountry() != null)
						benDetailsRMNCHOBJ.setCountryName(benAddressOBJ.getPermCountry());

					if (benAddressOBJ.getStatePerm() != null)
						benDetailsRMNCHOBJ.setStateId(benAddressOBJ.getStatePerm());
					if (benAddressOBJ.getPermState() != null)
						benDetailsRMNCHOBJ.setStateName(benAddressOBJ.getPermState());

					if (benAddressOBJ.getDistrictidPerm() != null) {
						benDetailsRMNCHOBJ.setDistrictid(benAddressOBJ.getDistrictidPerm());

					}
					if (benAddressOBJ.getDistrictnamePerm() != null) {
						benDetailsRMNCHOBJ.setDistrictname(benAddressOBJ.getDistrictnamePerm());

					}

					if (benAddressOBJ.getPermSubDistrictId() != null)
						benDetailsRMNCHOBJ.setBlockId(benAddressOBJ.getPermSubDistrictId());
					if (benAddressOBJ.getPermSubDistrict() != null)
						benDetailsRMNCHOBJ.setBlockName(benAddressOBJ.getPermSubDistrict());

					if (benAddressOBJ.getVillageidPerm() != null)
						benDetailsRMNCHOBJ.setVillageId(benAddressOBJ.getVillageidPerm());
					if (benAddressOBJ.getVillagenamePerm() != null)
						benDetailsRMNCHOBJ.setVillageName(benAddressOBJ.getVillagenamePerm());

					if (benAddressOBJ.getPermServicePointId() != null)
						benDetailsRMNCHOBJ.setServicePointID(benAddressOBJ.getPermServicePointId());
					if (benAddressOBJ.getPermServicePoint() != null)
						benDetailsRMNCHOBJ.setServicePointName(benAddressOBJ.getPermServicePoint());

					if (benAddressOBJ.getPermZoneID() != null)
						benDetailsRMNCHOBJ.setZoneID(benAddressOBJ.getPermZoneID());
					if (benAddressOBJ.getPermZone() != null)
						benDetailsRMNCHOBJ.setZoneName(benAddressOBJ.getPermZone());

					if (benAddressOBJ.getPermAddrLine1() != null)
						benDetailsRMNCHOBJ.setAddressLine1(benAddressOBJ.getPermAddrLine1());
					if (benAddressOBJ.getPermAddrLine2() != null)
						benDetailsRMNCHOBJ.setAddressLine2(benAddressOBJ.getPermAddrLine2());
					if (benAddressOBJ.getPermAddrLine3() != null)
						benDetailsRMNCHOBJ.setAddressLine3(benAddressOBJ.getPermAddrLine3());
					if (benAddressOBJ.getPermPinCode() != null)
						benDetailsRMNCHOBJ.setPinCode(benAddressOBJ.getPermPinCode());

					// related benids
					if (benDetailsRMNCHOBJ.getRelatedBeneficiaryIdsDB() != null) {

						String[] relatedBenIDsString = benDetailsRMNCHOBJ.getRelatedBeneficiaryIdsDB().split(",");
						Long[] relatedBenIDs = new Long[relatedBenIDsString.length];
						int pointer = 0;
						for (String s : relatedBenIDsString) {
							relatedBenIDs[pointer] = Long.valueOf(s);
							pointer++;
						}

						benDetailsRMNCHOBJ.setRelatedBeneficiaryIds(relatedBenIDs);
					}

					if (benDetailsOBJ.getCommunity() != null)
						benDetailsRMNCHOBJ.setCommunity(benDetailsOBJ.getCommunity());
					if (benDetailsOBJ.getCommunityId() != null)
						benDetailsRMNCHOBJ.setCommunityId(benDetailsOBJ.getCommunityId());
					if (benContactOBJ.getPreferredPhoneNum() != null)
						benDetailsRMNCHOBJ.setContact_number(benContactOBJ.getPreferredPhoneNum());

					if (benDetailsOBJ.getDob() != null)
						benDetailsRMNCHOBJ.setDob(benDetailsOBJ.getDob());
					if (benDetailsOBJ.getFatherName() != null)
						benDetailsRMNCHOBJ.setFatherName(benDetailsOBJ.getFatherName());
					if (benDetailsOBJ.getFirstName() != null)
						benDetailsRMNCHOBJ.setFirstName(benDetailsOBJ.getFirstName());
					if (benDetailsOBJ.getGender() != null)
						benDetailsRMNCHOBJ.setGender(benDetailsOBJ.getGender());
					if (benDetailsOBJ.getGenderId() != null)
						benDetailsRMNCHOBJ.setGenderId(benDetailsOBJ.getGenderId());

					if (benDetailsOBJ.getMaritalstatus() != null)
						benDetailsRMNCHOBJ.setMaritalstatus(benDetailsOBJ.getMaritalstatus());
					if (benDetailsOBJ.getMaritalstatusId() != null)
						benDetailsRMNCHOBJ.setMaritalstatusId(benDetailsOBJ.getMaritalstatusId());
					if (benDetailsOBJ.getMarriageDate() != null)
						benDetailsRMNCHOBJ.setMarriageDate(benDetailsOBJ.getMarriageDate());

					if (benDetailsOBJ.getReligion() != null)
						benDetailsRMNCHOBJ.setReligion(benDetailsOBJ.getReligion());
					if (benDetailsOBJ.getReligionID() != null)
						benDetailsRMNCHOBJ.setReligionID(benDetailsOBJ.getReligionID());
					if (benDetailsOBJ.getSpousename() != null)
						benDetailsRMNCHOBJ.setSpousename(benDetailsOBJ.getSpousename());

					if (benImageOBJ != null && benImageOBJ.getUser_image() != null)
						benDetailsRMNCHOBJ.setUser_image(benImageOBJ.getUser_image());

					// new fields
					benDetailsRMNCHOBJ.setRegistrationDate(benDetailsOBJ.getCreatedDate());
					if (benID != null)
						benDetailsRMNCHOBJ.setBenficieryid(benID);

					if (benDetailsOBJ.getLastName() != null)
						benDetailsRMNCHOBJ.setLastName(benDetailsOBJ.getLastName());

					if (benDetailsRMNCHOBJ.getCreatedBy() == null)
						if (benDetailsOBJ.getCreatedBy() != null)
							benDetailsRMNCHOBJ.setCreatedBy(benDetailsOBJ.getCreatedBy());

					// age calculation
					String ageDetails = "";
					int ageVal = 0;
					String ageUnit = null;
					if (benDetailsOBJ.getDob() != null) {

						Date date = new Date(benDetailsOBJ.getDob().getTime());
						Calendar cal = Calendar.getInstance();

						cal.setTime(date);

						int year = cal.get(Calendar.YEAR);
						int month = cal.get(Calendar.MONTH) + 1;
						int day = cal.get(Calendar.DAY_OF_MONTH);

						java.time.LocalDate todayDate = java.time.LocalDate.now();
						java.time.LocalDate birthdate = java.time.LocalDate.of(year, month, day);
						Period p = Period.between(birthdate, todayDate);

						int d = p.getDays();
						int mo = p.getMonths();
						int y = p.getYears();

						if (y > 0) {
							ageDetails = y + " years - " + mo + " months";
							ageVal = y;
							ageUnit = (ageVal > 1) ? "Years" : "Year";
						} else {
							if (mo > 0) {
								ageDetails = mo + " months - " + d + " days";
								ageVal = mo;
								ageUnit = (ageVal > 1) ? "Months" : "Month";
							} else {
								ageDetails = d + " days";
								ageVal = d;
								ageUnit = (ageVal > 1) ? "Days" : "Day";
							}
						}

					}

					benDetailsRMNCHOBJ.setAgeFull(ageDetails);
					benDetailsRMNCHOBJ.setAge(ageVal);
					if (ageUnit != null)
						benDetailsRMNCHOBJ.setAge_unit(ageUnit);

					resultMap = new HashMap<>();
					if (benHouseHoldRMNCHROBJ != null)
						resultMap.put("householdDetails", benHouseHoldRMNCHROBJ);
					else
						resultMap.put("householdDetails", new HashMap<String, Object>());

					if (benBotnBirthRMNCHROBJ != null)
						resultMap.put("bornbirthDeatils", benBotnBirthRMNCHROBJ);
					else
						resultMap.put("bornbirthDeatils", new HashMap<String, Object>());

					if (benCABCRMNCHROBJ != null)
						resultMap.put("cbacDetails", benCABCRMNCHROBJ);
					else
						resultMap.put("cbacDetails", new HashMap<String, Object>());

					resultMap.put("beneficiaryDetails", benDetailsRMNCHOBJ);

					resultMap.put("houseoldId", benDetailsRMNCHOBJ.getHouseoldId());
					resultMap.put("benficieryid", benDetailsRMNCHOBJ.getBenficieryid());
					resultMap.put("BenRegId", m.getBenRegId());

					// adding asha id / created by - user id
					if (benAddressOBJ.getCreatedBy() != null) {
						Integer userID = rMNCHMBenMappingRepo.getUserIDByUserName(benAddressOBJ.getCreatedBy());
						if (userID != null && userID > 0)
							resultMap.put("ashaId", userID);
					}
					// get HealthID of ben
					if (m.getBenRegId() != null) {
						List<String> healthID = fetchHealthIdByBenRegID(m.getBenRegId().longValue(), authorisation);
						if (healthID != null)
							resultMap.put("HealthID", healthID);
					}
					resultMap.put("ProviderServiceMapID", benDetailsRMNCHOBJ.getProviderServiceMapID());
					resultMap.put("VanID", m.getVanID());

					resultList.add(resultMap);

				} else {
					// mapping not available
				}
			} catch (Exception e) {
				logger.error("error for addressID :" + a.getId() + " and vanID : " + a.getVanID());
			}
		}

		Map<String, Object> response = new HashMap<>();
		response.put("data", resultList);
		response.put("pageSize", Integer.parseInt(door_to_door_page_size));
		response.put("totalPage", totalPage);
		return new Gson().toJson(response);
	}

	public List<String> fetchHealthIdByBenRegID(Long benRegID, String authorization) {
		Map<String, Long> requestMap = new HashMap<String, Long>();
		requestMap.put("beneficiaryRegID", benRegID);
		requestMap.put("beneficiaryID", null);
		JsonParser jsnParser = new JsonParser();
		HttpUtils utils = new HttpUtils();
		List<String> result = null;
		try {
			HashMap<String, Object> header = new HashMap<String, Object>();
			header.put("Authorization", authorization);
			String responseStr = utils.post(ConfigProperties.getPropertyByName("fhir-url")
					+ ConfigProperties.getPropertyByName("getHealthID"), new Gson().toJson(requestMap), header);
			JsonElement jsnElmnt = jsnParser.parse(responseStr);
			JsonObject jsnOBJ = new JsonObject();
			jsnOBJ = jsnElmnt.getAsJsonObject();
			if (jsnOBJ.get("data") != null && jsnOBJ.get("data").getAsJsonObject().get("BenHealthDetails") != null) {
				result = new ArrayList<String>();
				BenHealthIDDetails[] ben = InputMapper.gson().fromJson(
						new Gson().toJson(jsnOBJ.get("data").getAsJsonObject().get("BenHealthDetails")),
						BenHealthIDDetails[].class);
				for (BenHealthIDDetails value : ben) {
					if (value.getHealthId() != null)
						result.add(value.getHealthId());
				}

			}

		} catch (Exception e) {
			logger.info("Error while fetching ABHA" + e.getMessage());
			return null;
		}

		return result;

	}

	public NcdTbHrpData getHRP_NCD_TB_SuspectedStatus(Long benRegID, String authorization,
			RMNCHMBeneficiarydetail benDetails) throws IEMRException {
		NcdTbHrpData response = null;
		try {

			if (benRegID != null) {
				List<Object[]> obj = rMNCHCBACDetailsRepo.getVisitDetailsbyRegID(benRegID);
				if (obj != null && obj.size() > 0) {
					response = new NcdTbHrpData();
					Long visitCode = (((BigInteger) obj.get(0)[0])).longValue();
					String visitCategory = (String) obj.get(0)[1];
					switch (visitCategory) {
					case "General OPD":
						response = getConfirmedNCD_TB_Common(benRegID, visitCode);
						response.setConfirmed_hrp(getConfirmedHRP(benRegID, visitCode, authorization, benDetails));
						break;
					case "General OPD (QC)":
						response = getConfirmedNCD_TB_Common(benRegID, visitCode);
						response.setConfirmed_hrp(getConfirmedHRP(benRegID, visitCode, authorization, benDetails));
						break;
					case "PNC":
						response = getConfirmedNCD_TB_PNC(benRegID, visitCode);
						response.setConfirmed_hrp(getConfirmedHRP(benRegID, visitCode, authorization, benDetails));
						break;
					case "ANC":
						response.setConfirmed_hrp(getConfirmedHRP(benRegID, visitCode, authorization, benDetails));
						break;
					case "NCD care":
						response = getConfirmedNCD_TB_NCD_CARE(benRegID, visitCode);
						response.setConfirmed_hrp(getConfirmedHRP(benRegID, visitCode, authorization, benDetails));
						break;
					case "NCD screening":
						response = getConfirmedNCD_TB_Common(benRegID, visitCode);
						response.setConfirmed_hrp(getConfirmedHRP(benRegID, visitCode, authorization, benDetails));
						break;
					case "COVID-19 Screening":
						response = getConfirmedNCD_TB_Common(benRegID, visitCode);
						response.setConfirmed_hrp(getConfirmedHRP(benRegID, visitCode, authorization, benDetails));
						break;

					default:
					}
				}

			}
		} catch (Exception e) {
			logger.info("Error while getting confirmed status" + e.getMessage());
			throw new IEMRException("Error while getting confirmed status" + e.getMessage());

		}
		return response;
	}

	public String getConfirmedHRP(Long benRegID, Long visitCode, String authorization,
			RMNCHMBeneficiarydetail benDetails) throws IEMRException {
		String isHRP = "Pending";
		Map<String, Long> requestMap = new HashMap<String, Long>();
		requestMap.put("benRegID", benRegID);
		requestMap.put("visitCode", visitCode);
		JsonParser jsnParser = new JsonParser();
		HttpUtils utils = new HttpUtils();
		try {
			if (benDetails != null && benDetails.getGender() != null
					&& benDetails.getGender().equalsIgnoreCase("female")) {
				HashMap<String, Object> header = new HashMap<String, Object>();
				header.put("Authorization", authorization);
				String responseStr = utils.post(
						ConfigProperties.getPropertyByName("tm-url")
								+ ConfigProperties.getPropertyByName("get-HRP-Status"),
						new Gson().toJson(requestMap), header);
				JsonElement jsnElmnt = jsnParser.parse(responseStr);
				JsonObject jsnOBJ = new JsonObject();
				jsnOBJ = jsnElmnt.getAsJsonObject();
				if (jsnOBJ.get("data") != null && jsnOBJ.get("data").getAsJsonObject().get("isHRP") != null) {
					if (jsnOBJ.get("data").getAsJsonObject().get("isHRP").getAsBoolean())
						isHRP = "Yes";
					else
						isHRP = "No";
				}

			} else
				isHRP = "No";
		} catch (Exception e) {
			logger.info("Error while getting confirmed HRP status" + e.getMessage());
			throw new IEMRException("Error while getting confirmed HRP status" + e.getMessage());

		}

		return isHRP;

	}

	public NcdTbHrpData getConfirmedNCD_TB_PNC(Long benRegID, Long visitCode) throws IEMRException {
		NcdTbHrpData response = new NcdTbHrpData();
		String dp = null;
		if (visitCode != null && benRegID != null) {
			try {
				List<Object> obj = rMNCHCBACDetailsRepo.getDiagnosisProvidedPNC(benRegID, visitCode);
				if (obj != null && obj.size() > 0 && obj.get(0) != null) {
					dp = obj.get(0).toString();
					if (dp != null) {
						String diagnosis[] = dp.split(Pattern.quote("||"));
						if (diagnosis != null && diagnosis.length > 0) {
							StringBuffer sb = new StringBuffer();
							for (String s : diagnosis) {
								if (s.equalsIgnoreCase("Tuberculosis")) {
									response.setConfirmed_tb("Yes");
									response.setDiagnosis_status("Yes");
								} else {
									if (response.getConfirmed_tb() != null
											&& !response.getConfirmed_tb().equalsIgnoreCase("Yes"))
										response.setConfirmed_tb("No");
									response.setDiagnosis_status("Yes");
								}
								if (s.equalsIgnoreCase("Diabetes mellitus") || s.equalsIgnoreCase("Hypertension")
										|| s.equalsIgnoreCase("Breast cancer")
										|| s.equalsIgnoreCase("Mental health disorder")
										|| s.equalsIgnoreCase("Oral cancer")) {

									response.setConfirmed_ncd("Yes");
									response.setDiagnosis_status("Yes");
									sb.append(s).append(",");

								} else {
									if (response.getConfirmed_ncd() != null
											&& !response.getConfirmed_ncd().equalsIgnoreCase("Yes"))
										response.setConfirmed_ncd("No");
									response.setDiagnosis_status("Yes");

								}

							}
							if (sb.length() > 1)
								response.setConfirmed_ncd_diseases(sb.substring(0, sb.length() - 1));
						}

					}
				}
			} catch (Exception e) {
				logger.info("Error while getting confirmed NCD status" + e.getMessage());
				throw new IEMRException("Error while getting confirmed NCD status" + e.getMessage());

			}
		}
		if (response != null && response.getDiagnosis_status() == null)
			response.setDiagnosis_status("Pending");
		return response;
	}

	public NcdTbHrpData getConfirmedNCD_TB_Common(Long benRegID, Long visitCode) throws IEMRException {
		NcdTbHrpData response = new NcdTbHrpData();
		String dp = null;
		if (visitCode != null && benRegID != null) {
			try {
				List<Object> obj = rMNCHCBACDetailsRepo.getDiagnosisProvidedCommon(benRegID, visitCode);
				if (obj != null && obj.size() > 0 && obj.get(0) != null) {
					dp = obj.get(0).toString();
					if (dp != null) {
						String diagnosis[] = dp.split(Pattern.quote("||"));
						if (diagnosis != null && diagnosis.length > 0) {
							StringBuffer sb = new StringBuffer();
							for (String s : diagnosis) {

								if (s.equalsIgnoreCase("Tuberculosis")) {
									response.setConfirmed_tb("Yes");
									response.setDiagnosis_status("Yes");
								} else {
									if (response.getConfirmed_tb() != null
											&& !response.getConfirmed_tb().equalsIgnoreCase("Yes"))
										response.setConfirmed_tb("No");
									response.setDiagnosis_status("Yes");
								}
								if (s.equalsIgnoreCase("Diabetes mellitus") || s.equalsIgnoreCase("Hypertension")
										|| s.equalsIgnoreCase("Breast cancer")
										|| s.equalsIgnoreCase("Mental health disorder")
										|| s.equalsIgnoreCase("Oral cancer")) {

									response.setConfirmed_ncd("Yes");
									response.setDiagnosis_status("Yes");

									sb.append(s).append(",");

								} else {
									if (response.getConfirmed_ncd() != null
											&& !response.getConfirmed_ncd().equalsIgnoreCase("Yes"))
										response.setConfirmed_ncd("No");
									response.setDiagnosis_status("Yes");
								}

							}
							if (sb.length() > 1)
								response.setConfirmed_ncd_diseases(sb.substring(0, sb.length() - 1));

						}

					}
				}
			} catch (Exception e) {
				logger.info("Error while getting confirmed NCD status" + e.getMessage());
				throw new IEMRException("Error while getting confirmed NCD status" + e.getMessage());

			}
		}
		if (response != null && response.getDiagnosis_status() == null)
			response.setDiagnosis_status("Pending");
		return response;
	}

	public NcdTbHrpData getConfirmedNCD_TB_NCD_CARE(Long benRegID, Long visitCode) throws IEMRException {
		NcdTbHrpData response = new NcdTbHrpData();
		String dp = null;
		if (visitCode != null && benRegID != null) {
			try {
				List<Object> obj = rMNCHCBACDetailsRepo.getDiagnosisProvidedNCDCare(benRegID, visitCode);
				if (obj != null && obj.size() > 0 && obj.get(0) != null) {
					dp = obj.get(0).toString();
					if (dp != null) {
						String diagnosis[] = dp.split(Pattern.quote("||"));
						if (diagnosis != null && diagnosis.length > 0) {
							StringBuffer sb = new StringBuffer();
							for (String s : diagnosis) {

								if (s.equalsIgnoreCase("Tuberculosis")) {
									response.setConfirmed_tb("Yes");
									response.setDiagnosis_status("Yes");
								} else {
									if (response.getConfirmed_tb() != null
											&& !response.getConfirmed_tb().equalsIgnoreCase("Yes"))
										response.setConfirmed_tb("No");
									response.setDiagnosis_status("Yes");
								}
								if (s.equalsIgnoreCase("Diabetes mellitus") || s.equalsIgnoreCase("Hypertension")
										|| s.equalsIgnoreCase("Breast cancer")
										|| s.equalsIgnoreCase("Mental health disorder")
										|| s.equalsIgnoreCase("Oral cancer")) {

									response.setConfirmed_ncd("Yes");
									response.setDiagnosis_status("Yes");

									sb.append(s).append(",");

								} else {
									if (response.getConfirmed_ncd() != null
											&& !response.getConfirmed_ncd().equalsIgnoreCase("Yes"))
										response.setConfirmed_ncd("No");
									if (!response.getDiagnosis_status().equalsIgnoreCase("Yes"))
										response.setDiagnosis_status("Yes");
								}

							}
							if (sb.length() > 1)
								response.setConfirmed_ncd_diseases(sb.substring(0, sb.length() - 1));

						}

					}
				}
			} catch (Exception e) {
				logger.info("Error while getting confirmed NCD status" + e.getMessage());
				throw new IEMRException("Error while getting confirmed NCD status" + e.getMessage());

			}
		}
		if (response != null && response.getDiagnosis_status() == null)
			response.setDiagnosis_status("Pending");
		return response;
	}

}
