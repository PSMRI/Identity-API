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
package com.iemr.common.identity.repo.rmnch;

import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import com.iemr.common.identity.data.rmnch.RMNCHHouseHoldDetails;

import java.util.List;

@Repository
public interface RMNCHHouseHoldDetailsRepo extends CrudRepository<RMNCHHouseHoldDetails, Long> {
	@Query(" SELECT t FROM RMNCHHouseHoldDetails t WHERE t.id = :vanSerialNo AND t.VanID = :vanID")
	public RMNCHHouseHoldDetails getByIdAndVanID(@Param("vanSerialNo") long vanSerialNo, @Param("vanID") int vanID);

	@Query("SELECT t FROM RMNCHHouseHoldDetails t WHERE t.houseoldId = :houseoldId")
	List<RMNCHHouseHoldDetails> getByHouseHoldID(@Param("houseoldId") long houseoldId);

	// The Java field bound to the VanSerialNo column is literally named `id` with no
	// @SerializedName - any incoming JSON that happens to carry its own "id" key collides
	// with it during Gson deserialization and silently overwrites the intended VanSerialNo
	// value. Force it back to the row's own PK after save.
	@Transactional
	@Modifying
	@Query("UPDATE RMNCHHouseHoldDetails t SET t.id = :id WHERE t.houseHoldDetailsId = :id")
	void updateVanSerialNo(@Param("id") Long id);

	// FLW-1250: members registered in a household now (a total below this is not saved).
	@Query(value = "SELECT COUNT(*) FROM i_beneficiarydetails_rmnch b WHERE b.houseoldId = :houseoldId "
			+ "AND (b.Deleted IS NULL OR b.Deleted = 0)", nativeQuery = true)
	long countRegisteredMembers(@Param("houseoldId") Long houseoldId);
}
