/**
 * (c) St. Hesse,   2008
 *
 * $Id$
 */

package com.shesse.h2ha;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 
 * @author sth
 */
public class SyncInfo
{
	// /////////////////////////////////////////////////////////
	// Class Members
	// /////////////////////////////////////////////////////////
	/** */
	private static Logger log = LoggerFactory.getLogger(ControlCommandClient.class);

	/** */
	private FilePathHa filePath;

	/** */
	private volatile long beginIgnore = 0L;

	/** */
	private volatile long endIgnore = 0L;

	// /////////////////////////////////////////////////////////
	// Constructors
	// /////////////////////////////////////////////////////////
	/**
     */
	public SyncInfo(FilePathHa filePath)
	{
		log.debug("SyncInfo()");

		this.filePath = filePath;
	}

	// /////////////////////////////////////////////////////////
	// Methods
	// /////////////////////////////////////////////////////////
	/**
	 * @return the filePath
	 */
	public FilePathHa getFilePath()
	{
		return filePath;
	}

	/**
	 * @return the beginIgnore
	 */
	public long getBeginIgnore()
	{
		return beginIgnore;
	}

	/**
	 * @param beginIgnore
	 *            the beginIgnore to set
	 */
	public void setBeginIgnore(long beginIgnore)
	{
		this.beginIgnore = beginIgnore;
	}

	/**
	 * @return the endIgnore
	 */
	public long getEndIgnore()
	{
		return endIgnore;
	}

	/**
	 * @param endIgnore
	 *            the endIgnore to set
	 */
	public void setEndIgnore(long endIgnore)
	{
		this.endIgnore = endIgnore;
	}


	// /////////////////////////////////////////////////////////
	// Inner Classes
	// /////////////////////////////////////////////////////////
}
